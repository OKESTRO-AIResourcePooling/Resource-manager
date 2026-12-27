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
CM_COMPUTE_MIN = 0.6   # 절대 경계(classify.py 와 같은 값): cm ≥ 0.6 이면 연산 집약 후보
THETA = 0.24           # 조합 내 cm 차이 임계
#   동종 조합의 차이(최대 0.150)와 이종 조합의 차이(최소 0.337) 사이의 가운데 값

sys.path.insert(0, os.environ.get("KRAKEN_ROOT", "/opt/kraken"))
try:
    from profiler.kernel_class.classify import summarize
    from profiler.kernel_class.patterns import classify_kernel_name
except Exception:
    sys.path.insert(0, os.path.abspath("."))
    from profiler.kernel_class.classify import summarize
    from profiler.kernel_class.patterns import classify_kernel_name

try:                          # 반복 주기 분석은 numpy 가 있을 때만 수행함 — 없으면 주기 항목을 비워 둠
    import numpy as np
    from profiler.timeseries.periodicity import detect_period
except Exception as _e:
    np, detect_period = None, None
    print("[scan][경고] 주기 분석을 쓸 수 없다(%r) — period_s 를 내지 않는다" % (_e,), flush=True)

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
                            "rt": int(p[6]) / 1e9, "c": 0, "m": 0, "u": 0, "bins": None}
            elif c == b"A|":
                if self.cur is not None:
                    p = ln.split(b"|", 3)
                    k = name_class(p[3].decode("utf-8", "replace"))
                    self.cur["c" if k == "COMPUTE" else "m" if k == "MEMORY" else "u"] += int(p[2])
            elif c == b"P|":
                if self.cur is not None:
                    p = ln.split(b"|")
                    self.cur["bins"] = (int(p[1]) / 1000.0, [int(x) for x in p[2:]])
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

    def period(self, now):
        """최근 창의 반복 주기. 50 ms 칸의 커널 실행 시간을 이어 자기상관으로 계산함
        (profiler/timeseries/periodicity.detect_period 의 판정식 · 임계 사용).
        반환 (주기 s 또는 None, 세기). 칸이 50 ms 이므로 0.1 s 보다 짧은 주기는 None 을 반환함."""
        bl = [b for b in self.blocks if b["rt"] >= now - WINDOW_S - 1.0 and b.get("bins")]
        if len(bl) < 5 or detect_period is None:
            return None, 0.0
        dt = bl[0]["bins"][0]
        t0 = bl[0]["start"]
        n = int((bl[-1]["start"] - t0) / 1e9 / dt) + len(bl[-1]["bins"][1])
        if not 0 < n <= 4000:
            return None, 0.0
        x = np.zeros(n)
        for b in bl:                                  # 덩어리 사이의 유휴 구간은 0 으로 남음
            i = int(round((b["start"] - t0) / 1e9 / dt))
            v = b["bins"][1][:n - i]
            x[i:i + len(v)] = v
        if x.std() < 0.05 * max(x.mean(), 1.0):
            return None, 0.0                          # 연속 실행 — 주기 없음
        r = detect_period(x, dt, min_lag_s=2 * dt, max_lag_s=WINDOW_S / 2)
        return (float(r["period_s"]) if r["periodic"] else None), float(r["strength"])

    def window(self, now):
        """최근 WINDOW_S 초(실시간 기준)의 통계. 덩어리가 없으면 None."""
        # 덩어리는 창이 끝난 뒤(다음 커널 · 플러시 시점) 기록되므로 덩어리 하나(1 s)만큼 여유를 둠
        bl = [b for b in self.blocks if b["rt"] >= now - WINDOW_S - 1.0]
        if not bl:
            return None
        n = sum(b["n"] for b in bl)
        c = sum(b["c"] for b in bl)
        m = sum(b["m"] for b in bl)
        u = sum(b["u"] for b in bl)
        span = sum(min(b["end"] - b["start"], int(1.5e9)) for b in bl if b["n"] > 0) / 1e9
        tot = c + m + u
        # 발사율 = 첫 덩어리 시작부터 마지막 덩어리 시작까지의 커널 수 ÷ 그 사이의 시간.
        #   덩어리 길이(1 s)로 나누면 유휴 구간이 빠져 게이트에 걸린 작업의 속도가 실제보다 크게 나오므로
        #   시작 간격으로 나눔
        el = (bl[-1]["start"] - bl[0]["start"]) / 1e9 if len(bl) > 1 else 0.0
        return {"n_kernels": n, "cm": (c / (c + m)) if (c + m) > 0 else None,
                "uncertain": (u / tot) if tot > 0 else 1.0,
                "coverage": min(1.0, span / WINDOW_S),
                "run_s": (now - self.run_rt0) if self.run_rt0 is not None else 0.0,
                "kernels_per_s": (sum(b["n"] for b in bl[:-1]) / el) if el > 0 else 0.0,
                "busy_frac": (sum(b["dur"] for b in bl[:-1]) / (el * 1e9)) if el > 0 else 0.0,
                "blocks": len(bl), "age_s": now - bl[-1]["rt"]}


def decide_labels(cms):
    """{작업: cm} → {작업: COMPUTE_BOUND | MEMORY_BOUND | UNKNOWN}  (조합 내 차이 + 절대 경계)

    함께 실행되는 작업 중 가장 큰 cm(hi)을 기준으로:
      · 연산 집약: cm ≥ CM_COMPUTE_MIN 이고 hi 와의 차이가 THETA 미만
      · 메모리 집약: cm < CM_COMPUTE_MIN 이고 hi 와의 차이가 THETA 이상이며, hi 가 연산 집약
      · 그 밖: UNKNOWN (근거 없음 → 와이어러는 선언만 사용)
    두 조건을 함께 요구하는 이유 — 게이트를 잘못 해제하면 상대 작업의 계약이 깨지고, 잘못 걸면 이득만
    줄어들기 때문임. 해제 근거(메모리 집약)와 선언에 반하는 판정은 두 조건을 모두 만족할 때만 냄.
    작업이 하나뿐이면 비교 대상이 없으므로 모두 UNKNOWN 임.
    """
    out = {t: "UNKNOWN" for t in cms}
    if len(cms) < 2:
        return out
    hi = max(cms.values())
    for t, cm in cms.items():
        if cm >= CM_COMPUTE_MIN and (hi - cm) < THETA:
            out[t] = "COMPUTE_BOUND"
        elif cm < CM_COMPUTE_MIN and (hi - cm) >= THETA and hi >= CM_COMPUTE_MIN:
            out[t] = "MEMORY_BOUND"
    return out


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
