#!/usr/bin/env python3
"""워크로드 성격 관측을 게이트 배치에 연결하는 스캐너.

트레이서가 테넌트 디렉터리에 남기는 trace.<pid>.txt 를 주기적으로 조회하고, 표본 충분성 게이트를
통과한 것만 분류해 같은 위치에 `obs_class` 로 기록함. Go 와이어러(bless_feeder.go)가
`class`(선언)와 함께 이 파일을 읽음.

기본 꺼짐. 이 프로세스를 실행하지 않으면 `obs_class` 가 생성되지 않고, 와이어러는 선언만 사용함.

게이트: 경과 >= GATE_S 초 AND 누적 커널 >= GATE_KERNELS 개
  · GATE_S 3.0 — 측정 대상 워크로드 중 분류가 가장 늦게 안정된 시점(decode)
    (decode 는 앞부분의 prefill 국면 때문에 커널 수를 늘려도 해결되지 않음)
  · GATE_KERNELS 180 — 관측된 오판의 최대 커널 수(15)와 정답 최소 커널 수(180) 사이의 하한
  · 두 축이 모두 필요함: 커널 수만 쓰면 발사율이 높은 워크로드 기준으로 대기가 길어지고,
    시간만 쓰면 발사율이 낮은 워크로드가 적은 커널로 통과함

게이트 통과 전에는 `obs_class` 를 기록하지 않음 (와이어러에는 UNKNOWN 과 같음).

분석 입력: tracer 의 집계 기록(KTRACE_AGG_MS — 1 s 창의 커널 이름별 합계)을 TraceReader 가
늘어난 부분만 읽음. 누적 분류(scan_once)는 커널별 기록을 읽음.
"""
import argparse
import glob
import json
import os
import sys
import time
from collections import deque

GATE_S = 3.0
GATE_KERNELS = 180
WINDOW_S = 10.0        # 분류 창(초). 더 짧으면 decode 의 cm 편차가 커짐

sys.path.insert(0, os.environ.get("KRAKEN_ROOT", "/opt/kraken"))
try:
    from profiler.kernel_class.classify import summarize
    from profiler.kernel_class.patterns import classify_kernel_name
except Exception:
    sys.path.insert(0, os.path.abspath("."))
    from profiler.kernel_class.classify import summarize
    from profiler.kernel_class.patterns import classify_kernel_name

_NAME_CLASS = {}       # 커널 이름 → COMPUTE|MEMORY|UNCERTAIN (이름 종류가 수십~수백 개이므로 전부 캐시함)


def name_class(name):
    c = _NAME_CLASS.get(name)
    if c is None:
        c = classify_kernel_name(name)[0]
        if len(_NAME_CLASS) < 100000:
            _NAME_CLASS[name] = c
    return c


class TraceReader:
    """한 작업의 tracer 출력(집계 모드)을 늘어난 부분만 읽어 1 s 덩어리의 목록으로 유지함."""
    KEEP_S = 3 * WINDOW_S
    MAX_READ = 8 * 1024 * 1024        # 한 번에 읽는 상한. 초과분은 건너뛰고 끝쪽을 읽음

    def __init__(self, d, gap_s=6.0):
        self.gap_s = gap_s            # 이보다 길게 쉬면 활동이 끊긴 것으로 판단함
        self.run_rt0 = None           # 현재 이어지는 활동의 시작 시각(실시간)
        self.d = d
        self.path = None
        self.ino = None
        self.off = 0
        self.tail = b""
        self.cur = None               # 읽는 중인 덩어리
        self.blocks = deque()         # 완료된 덩어리
        self.raw_mode = False
        self.agg_seen = False
        self.skipped = 0

    def _active(self):
        """현재 기록 중인 파일 = 가장 최근에 수정된, 비어 있지 않은 trace.<pid>.txt
        (LD_PRELOAD 가 컨테이너의 모든 프로세스에 적용되어 빈 파일이 함께 생김.
         크기 기준으로 고르면 devID 가 재사용될 때 이전 작업의 기록이 선택될 수 있음)"""
        best, bt = None, -1.0
        for p in glob.glob(os.path.join(self.d, "trace.*.txt")):
            try:
                st = os.stat(p)
            except OSError:
                continue
            if st.st_size > 0 and st.st_mtime > bt:
                best, bt = p, st.st_mtime
        return best

    def poll(self):
        p = self._active()
        if p is None:
            return
        try:
            st = os.stat(p)
        except OSError:
            return
        if p != self.path or st.st_ino != self.ino or st.st_size < self.off:
            # 새 파일(새 프로세스 · 회전) — 처음부터 읽고, 읽던 덩어리는 버림
            if self.path is not None and p != self.path:
                self.blocks.clear()   # 다른 프로세스의 기록 — 이전 프로세스의 창을 이어 쓰지 않음
                self.run_rt0 = None
            self.path, self.ino, self.off, self.tail, self.cur = p, st.st_ino, 0, b"", None
            self.raw_mode = False
        if st.st_size == self.off:
            return
        with open(p, "rb") as f:
            if st.st_size - self.off > self.MAX_READ:
                self.skipped += st.st_size - self.off - self.MAX_READ
                self.off = st.st_size - self.MAX_READ
                self.tail, self.cur = b"", None
            f.seek(self.off)
            data = f.read(st.st_size - self.off)
        self.off += len(data)
        lines = (self.tail + data).split(b"\n")
        self.tail = lines.pop()       # 마지막 줄은 기록 중일 수 있음
        for ln in lines:
            self._line(ln)
        last = self.blocks[-1]["rt"] if self.blocks else 0.0
        while self.blocks and self.blocks[0]["rt"] < last - self.KEEP_S:
            self.blocks.popleft()

    def _line(self, ln):
        if not ln:
            return
        c = ln[:2]
        try:
            if c == b"W|":
                p = ln.split(b"|")
                self.cur = {"start": int(p[1]), "end": int(p[2]), "n": int(p[3]), "dur": int(p[4]),
                            "rt": int(p[6]) / 1e9, "c": 0, "m": 0, "u": 0}
            elif c == b"A|":
                if self.cur is not None:
                    p = ln.split(b"|", 3)
                    k = name_class(p[3].decode("utf-8", "replace"))
                    self.cur["c" if k == "COMPUTE" else "m" if k == "MEMORY" else "u"] += int(p[2])
            elif c == b"E|":
                if self.cur is not None and int(ln.split(b"|")[1]) == self.cur["start"]:
                    if self.cur["n"] > 0 and (self.run_rt0 is None or not self.blocks
                                              or self.cur["rt"] - self.blocks[-1]["rt"] > self.gap_s):
                        self.run_rt0 = self.cur["rt"]
                    self.blocks.append(self.cur)
                self.cur = None
            elif c == b"K|":
                self.raw_mode = True
            elif ln.startswith(b"#agg|"):
                self.agg_seen = True
        except (ValueError, IndexError):
            self.cur = None           # 손상된 줄 — 해당 덩어리를 버림


def trace_stats(path):
    """(커널 수, 경과 초) — 전체 파싱 없이 첫 / 마지막 타임스탬프만 확인."""
    n = 0
    t0 = None
    t1 = None
    with open(path, "rb") as f:
        for line in f:
            if not line.startswith(b"K|"):
                continue
            n += 1
            try:
                ts = int(line.split(b"|", 3)[1])
            except Exception:
                continue
            if t0 is None:
                t0 = ts
            t1 = ts
    if t0 is None or t1 is None:
        return n, 0.0
    return n, (t1 - t0) / 1e9


def newest_trace(d):
    """워크로드 프로세스의 트레이스 = 가장 큰 파일
    (LD_PRELOAD 가 컨테이너의 모든 프로세스에 적용되어 bash / cat 등의 트레이스는 0 B 로 남음)."""
    best, bt = None, -1
    for p in glob.glob(os.path.join(d, "trace.*.txt")):
        try:
            sz = os.stat(p).st_size
        except OSError:
            continue
        if sz > bt:
            bt, best = sz, p
    return best


def scan_once(sockdir, log):
    n_written = 0
    for d in sorted(glob.glob(os.path.join(sockdir, "*"))):
        if not os.path.isdir(d):
            continue
        tenant = os.path.basename(d)
        tr = newest_trace(d)
        if tr is None:
            continue
        meta_p = os.path.join(d, "obs_meta.json")
        prev = {}
        if os.path.exists(meta_p):
            try:
                prev = json.load(open(meta_p))
            except Exception:
                prev = {}
        n, el = trace_stats(tr)
        if el < GATE_S or n < GATE_KERNELS:
            # 아직 분류가 나오지 않은 이유를 기록함
            if prev.get("gate") != "waiting" or prev.get("n_kernels") != n:
                json.dump({"gate": "waiting", "n_kernels": n,
                           "elapsed_s": round(el, 3),
                           "need": {"s": GATE_S, "kernels": GATE_KERNELS},
                           "ts": round(time.time(), 3)},
                          open(meta_p, "w"), ensure_ascii=False)
            continue
        try:
            r = summarize(tr, tenant, workload_type=None)
        except Exception as e:
            json.dump({"gate": "error", "err": "%s: %s" % (type(e).__name__, e),
                       "ts": round(time.time(), 3)},
                      open(meta_p, "w"), ensure_ascii=False)
            continue
        cls = r["classification"]
        if prev.get("gate") == "passed" and prev.get("classification") == cls:
            continue
        json.dump({"gate": "passed", "classification": cls,
                   "confidence": r["confidence"],
                   "cm": r["compute_memory_ratio"],
                   "n_kernels": n, "elapsed_s": round(el, 3),
                   "ts": round(time.time(), 3)},
                  open(meta_p, "w"), ensure_ascii=False)
        tmp = os.path.join(d, ".obs_class.tmp")
        with open(tmp, "w") as f:
            f.write(cls)
        os.replace(tmp, os.path.join(d, "obs_class"))   # 원자적 교체
        log("%.2f\t%s\t%s\tconf=%s\tcm=%s\tn=%d\tel=%.2f"
            % (time.time(), tenant, cls, r["confidence"],
               r["compute_memory_ratio"], n, el))
        n_written += 1
    return n_written


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sock-dir", default="/var/lib/kraken/socks")
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--log", default=os.environ.get(
        "KRAKEN_SCAN_LOG", "/tmp/kraken_scan_loop.log"))
    ap.add_argument("--duration", type=float, default=0)
    a = ap.parse_args()
    lg = open(a.log, "a")

    def log(line):
        lg.write(line + "\n")
        lg.flush()
        print("[scan] " + line, flush=True)

    log("# START sock=%s gate=%ss/%dkernels" % (a.sock_dir, GATE_S, GATE_KERNELS))
    t0 = time.time()
    try:
        while True:
            scan_once(a.sock_dir, log)
            if a.duration and time.time() - t0 > a.duration:
                break
            time.sleep(a.interval)
    finally:
        log("# END")
        lg.close()


if __name__ == "__main__":
    main()
