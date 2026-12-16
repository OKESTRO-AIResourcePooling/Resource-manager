#!/usr/bin/env python3
"""Deep Scanner — 관측 기반 분류를 게이트 배치에 연결하는 스캐너.

트레이서가 테넌트 디렉터리에 남기는 trace.<pid>.txt 를 주기적으로 조회하고, 표본 충분성 게이트를
통과한 것만 분류해 같은 위치에 `obs_class` 로 기록함. device-plugin 자동 배선(bless_feeder.go)이
`class`(선언)와 함께 이 파일을 읽음.

기본 꺼짐. 이 프로세스를 실행하지 않으면 `obs_class` 가 생성되지 않고, 자동 배선은 선언만 사용함.

게이트: 경과 >= GATE_S 초 AND 누적 커널 >= GATE_KERNELS 개
  · GATE_S 3.0 — 측정 대상 워크로드 중 분류가 가장 늦게 안정된 시점(decode)
    (decode 는 앞부분의 prefill 국면 때문에 커널 수를 늘려도 해결되지 않음)
  · GATE_KERNELS 180 — 관측된 오판의 최대 커널 수(15)와 정답 최소 커널 수(180) 사이의 하한
  · 두 축이 모두 필요함: 커널 수만 쓰면 발사율이 높은 워크로드 기준으로 대기가 길어지고,
    시간만 쓰면 발사율이 낮은 워크로드가 적은 커널로 통과함

게이트 통과 전에는 `obs_class` 를 기록하지 않음 (자동 배선에는 UNKNOWN 과 같음).
"""
import argparse
import glob
import json
import os
import sys
import time

GATE_S = 3.0
GATE_KERNELS = 180

sys.path.insert(0, os.environ.get("KRAKEN_ROOT", "/opt/kraken"))
try:
    from profiler.kernel_class.classify import summarize
except Exception:
    sys.path.insert(0, os.path.abspath("."))
    from profiler.kernel_class.classify import summarize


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
