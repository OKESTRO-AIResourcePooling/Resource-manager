#!/usr/bin/env python3
"""워크로드 성격 관측을 게이트 배치에 연결하는 스캐너.

tracer(kernel_tracer.so)가 테넌트 디렉터리에 남기는 기록을 주기적으로 읽어, 작업마다 최근 창의
성격(연산 집약 / 메모리 집약)을 판정하고 같은 위치에 `obs_class` · `obs_meta.json` 으로 기록함.
Go 와이어러(bless_feeder.go)가 `class`(선언)와 함께 `obs_class` 를 읽음(KRAKEN_SCANNER_LINK=1).

판정 방식:

  ① 창 분류      최근 WINDOW_S 초만 사용함(누적 분류는 초기 구간의 영향이 오래 남음)
  ② 조합 내 차이 절대 경계만으로 나누지 않고, 함께 실행되는 작업끼리의 cm 차이가 THETA 이상일 때만
                 서로 다른 성격으로 판정함(경계 근처의 값이 흔들려도 판정이 바뀌지 않게 함)
  ③ 기록 형식    tracer 의 집계 모드(KTRACE_AGG_MS)를 읽음 — 1 s 창의 커널 이름별 합계.
                 파일을 처음부터 다시 읽지 않고 늘어난 부분만 읽음
  ④ 이행 확인    관측만으로 게이트를 해제한 뒤(선언 없는 작업) 상대 작업의 커널 발사율이 해제 전보다
                 FULFILL_DROP 넘게 줄면 되돌려 확인함. 해제가 원인이면 해당 조합은 다시 해제하지 않음

상주 운용:
  · 실행 중인 작업만 대상으로 함(bless 소켓 연결 가능 여부). 종료된 작업의 기록은 삭제함
    (devID 가 재사용될 때 이전 작업의 기록이 섞이지 않게 함)
  · obs_class 는 매 스캔마다 갱신함(하트비트). 와이어러는 갱신이 끊긴 파일을 사용하지 않으므로
    스캐너가 종료되면 선언만 사용하는 동작으로 돌아감
  · 판정 근거가 없으면 UNKNOWN 을 기록함(와이어러에서는 관측 없음과 같음)

이 프로세스를 실행하지 않거나 tracer 가 꺼져 있으면 obs_class 가 생성되지 않으며, 와이어러는
  선언만 사용함
"""
import argparse
import glob
import json
import os
import re
import socket
import sys
import time
import urllib.request
from collections import deque

# ── 상수 ─────────────────────────────────────────────
WINDOW_S = 10.0        # 분류 창(초). 더 짧으면 decode 의 cm 편차가 커짐
GATE_KERNELS = 180     # 판정에 필요한 최소 커널 수
#   창이 채워졌는지는 끊기지 않고 활동한 시간으로 판단함(run_s ≥ WINDOW_S).
#     경과 시간만 보면 준비 단계의 커널만 실행한 작업이 잘못 판정될 수 있음.
#     활동이 fresh_s(6 s) 넘게 끊기면 처음부터 다시 계산함
CM_COMPUTE_MIN = 0.6   # 절대 경계(classify.py 와 같은 값): cm ≥ 0.6 이면 연산 집약 후보
THETA = 0.24           # 조합 내 cm 차이 임계
#   동종 조합의 차이(최대 0.150)와 이종 조합의 차이(최소 0.337) 사이의 가운데 값
UNCERTAIN_MAX = 0.2    # 미분류 커널 시간이 이보다 많으면 근거 부족으로 처리
FULFILL_DROP = 0.20    # 게이트 해제 후 상대 작업의 발사율이 해제 전의 80 % 아래로 내려가면 이행 실패로 판단
#   성능 저하 20 % 초과 시 간섭으로 판단하는 기준과 같음(정상 이종 조합의 저하는 9~12 % 수준)
LOG_MAX = 16 * 1024 * 1024   # 판정 로그 상한
RAW_WARN = "tracer 가 집계 모드가 아니다(커널마다 한 줄) — 상주 분석 대상이 아니다. 플러그인 --tracer-agg-ms 를 확인하라"

sys.path.insert(0, os.environ.get("KRAKEN_ROOT", "/opt/kraken"))
try:
    from profiler.kernel_class.patterns import classify_kernel_name
except Exception:
    sys.path.insert(0, os.path.abspath("."))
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


def sock_alive(d):
    """해당 디렉터리에 연결 가능한 bless 소켓이 있는지 확인(파일 존재가 아니라 수신 여부 기준)."""
    for p in glob.glob(os.path.join(d, "bless-*.sock")):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            s.connect(p)
            s.send(b"ping")           # libbless 가 처리하지 않는 명령이므로 영향 없음
            return True
        except OSError:
            continue
        finally:
            s.close()
    return False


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


class Scanner:
    def __init__(self, sock_dir, log, now_fn=time.time, alive_fn=sock_alive, status_fn=None,
                 interval=2.0):
        self.sock_dir = sock_dir
        self.log = log
        self.now = now_fn
        self.alive = alive_fn
        self.status = status_fn       # → {tenant: armed(bool)} 또는 None(조회 실패)
        self.interval = interval
        self.readers = {}
        self.last_label = {}
        self.blocked = None           # 이행 실패로 차단한 조합(frozenset) — 구성이 바뀌면 해제됨
        self.episode = None           # 현재 게이트를 해제한 조합의 기준선
        self.warned = set()
        self.n_scan = 0
        self.fresh_s = 2.0 + 2 * interval   # tracer 창 1 s + 플러시 여유 1 s + 스캔 주기 × 2

    def _warn(self, key, msg):
        if key not in self.warned:
            self.warned.add(key)
            self.log("[경고] " + msg)

    def _gc(self, d, now):
        """종료된 작업의 기록을 삭제함(유예 60 s — 와이어러의 소켓 유예보다 길게 둠).
        디스크 증가와 devID 재사용 시 기록이 섞이는 것을 방지함."""
        for p in glob.glob(os.path.join(d, "trace.*.txt")) + glob.glob(os.path.join(d, "trace.*.txt.1")):
            try:
                if re.fullmatch(r"trace\.\d+\.txt(\.1)?", os.path.basename(p)) and now - os.stat(p).st_mtime > 60.0:
                    os.remove(p)
            except OSError:
                pass
        for f in ("obs_class", "obs_meta.json"):
            try:
                os.remove(os.path.join(d, f))
            except OSError:
                pass

    @staticmethod
    def _declared(d):
        """선언 class(와이어러가 읽는 파일과 같음). 없으면 빈 문자열."""
        try:
            c = open(os.path.join(d, "class")).read().strip()
        except OSError:
            return ""
        return c if c in ("compute", "memory") else ""

    def _extras(self, t, d, gate, now):
        """반복 주기 · 메모리 최고치. 값이 없으면 None(0 으로 채우지 않음)."""
        per, strength = (None, 0.0)
        if gate in ("passed", "low-confidence"):
            per, strength = self.readers[t].period(now)
        mem = {}
        try:                                          # 종료 감지기(term_online)가 1 s 마다 기록하는 작업별 GPU 메모리
            m = json.load(open(os.path.join(d, "gpu_mem.json")))
            if now - m["ts"] <= 10.0:
                mem = m
        except (OSError, ValueError, KeyError, TypeError):
            pass
        return {"period_s": per, "period_strength": round(strength, 3),
                "gpu_mem_mb": mem.get("mem_mb"), "gpu_mem_peak_mb": mem.get("peak_mb")}

    def _write(self, d, label, meta):
        tmp = os.path.join(d, ".obs_class.tmp")
        with open(tmp, "w") as f:
            f.write(label)
        os.replace(tmp, os.path.join(d, "obs_class"))        # 원자적 교체 + 매 스캔 갱신(하트비트)
        tmp = os.path.join(d, ".obs_meta.tmp")
        with open(tmp, "w") as f:
            json.dump(meta, f, ensure_ascii=False)
        os.replace(tmp, os.path.join(d, "obs_meta.json"))

    def scan(self):
        now = self.now()
        self.n_scan += 1
        live, stats = {}, {}
        for d in sorted(glob.glob(os.path.join(self.sock_dir, "*"))):
            if not os.path.isdir(d):
                continue
            t = os.path.basename(d)
            if not self.alive(d):
                self.readers.pop(t, None)
                self.last_label.pop(t, None)
                self._gc(d, now)
                continue
            r = self.readers.get(t)
            if r is None:
                r = self.readers[t] = TraceReader(d, gap_s=self.fresh_s)
            try:
                r.poll()
            except OSError as e:
                self._warn("read-" + t, "%s: 기록을 읽지 못했다(%r) — 이번 주기 판정 보류" % (t, e))
            live[t] = d
            stats[t] = r.window(now)
        # 판정 대상 = 최소 커널 수와 활동 시간을 만족한 작업
        cms, gate = {}, {}
        for t, w in stats.items():
            r = self.readers[t]
            if r.raw_mode and not r.agg_seen:
                gate[t] = "raw-mode"
                self._warn("raw-" + t, "%s: %s" % (t, RAW_WARN))
            elif w is None:
                gate[t] = "no-data" if r.path is None else "idle"
            elif w["age_s"] > self.fresh_s:
                gate[t] = "idle"
            elif w["run_s"] < WINDOW_S or w["n_kernels"] < GATE_KERNELS:
                gate[t] = "waiting"
            elif w["cm"] is None or w["uncertain"] > UNCERTAIN_MAX:
                gate[t] = "low-confidence"
            else:
                gate[t] = "passed"
                cms[t] = w["cm"]
        labels = decide_labels(cms)
        members = frozenset(live)
        if self.blocked is not None and self.blocked != members:
            self.log("이행 후퇴 해제 — 작업 구성이 바뀌었다(%s → %s)" % (sorted(self.blocked), sorted(members)))
            self.blocked = None
        # 관측만으로 해제되는 작업 = 선언이 없고 메모리 집약으로 판정된 작업.
        #   선언(memory)으로 해제된 작업은 와이어러가 선언에 따라 처리하므로 대상이 아님
        declared = {t: self._declared(d) for t, d in live.items()}

        def obs_relaxed(lb):
            return {t for t, l in lb.items() if l == "MEMORY_BOUND" and not declared.get(t)}

        note = ""
        relaxed = obs_relaxed(labels)
        gated = {t for t in members if t not in relaxed and stats.get(t)}
        if self.blocked != members:
            self._fulfillment(now, members, relaxed, gated, stats)
        verifying = self.episode is not None and self.episode.get("phase") == "verify"
        if relaxed and (self.blocked == members or verifying):
            # 해제 근거(MEMORY_BOUND)만 철회함 — REVERT 는 와이어러가 즉시 되돌리는 표시임(UNKNOWN 은 몇 번 유예함).
            #   연산 집약 판정은 유지함(잘못된 memory 선언을 되돌리는 근거)
            labels = {t: ("REVERT" if t in relaxed else l) for t, l in labels.items()}
            note = "fulfillment-verify" if self.blocked != members else "fulfillment-fallback"
        hi = max(cms.values()) if cms else None
        for t, d in live.items():
            lab = labels.get(t, "UNKNOWN")
            w = stats[t] or {}
            meta = {"gate": gate[t], "classification": lab,
                    "cm": round(w["cm"], 4) if w.get("cm") is not None else None,
                    "n_kernels": w.get("n_kernels"), "coverage": round(w.get("coverage", 0.0), 3),
                    "run_s": round(w.get("run_s", 0.0), 1),
                    "uncertain": round(w.get("uncertain", 1.0), 3),
                    "kernels_per_s": round(w.get("kernels_per_s", 0.0), 1),
                    "busy_frac": round(w.get("busy_frac", 0.0), 4),
                    "window_s": WINDOW_S, "rule": "pair-diff+absolute",
                    "peers": len(cms), "hi_cm": round(hi, 4) if hi is not None else None,
                    **self._extras(t, d, gate[t], now),
                    "theta": THETA, "note": note, "ts": round(now, 3)}
            try:
                self._write(d, lab, meta)
            except OSError as e:
                self._warn("write-" + t, "%s: obs_class 를 쓰지 못했다(%r)" % (t, e))
            if self.last_label.get(t) != (lab, gate[t]):
                self.last_label[t] = (lab, gate[t])
                self.log("%.2f\t%s\t%s\tgate=%s\tcm=%s\tn=%s\tcover=%s\tpeers=%d%s"
                         % (now, t, lab, gate[t], meta["cm"], meta["n_kernels"], meta["coverage"],
                            len(cms), ("\t" + note) if note else ""))
        return {"live": len(live), "passed": len(cms), "labels": labels, "gate": gate, "stats": stats}

    def _fulfillment(self, now, members, relaxed, gated, stats):
        """④ 이행 확인 — 관측으로 게이트를 해제한 것이 상대 작업을 저하시키는지 확인함.

        base    해제 전: 게이트가 걸린 작업의 커널 발사율을 기준선으로 계속 갱신함
        relaxed 해제 후 한 창이 지나면 기준선과 비교함. (1−FULFILL_DROP) 아래가 한 창만큼 이어지면 verify 로 전환함
        verify  게이트를 다시 걸고 한 창 뒤의 발사율을 해제 상태의 발사율과 비교함.
                해제가 원인이면 해당 조합을 차단하고(구성이 바뀔 때까지), 되돌려도 빨라지지 않으면
                그 값을 새 기준선으로 삼아 다시 해제할 수 있게 함
          확인 단계를 두는 이유: 시작 직후에는 쌓인 크레딧으로 몫보다 빠르게 실행되어 기준선이 높게
          측정될 수 있음"""
        if not relaxed or not gated:
            if self.episode is None or self.episode["phase"] != "verify" or self.episode["members"] != members:
                self.episode = None
            return
        rate = {t: stats[t]["kernels_per_s"] for t in gated if stats.get(t) and stats[t]["kernels_per_s"] > 0}
        ep = self.episode
        if ep is None or ep["members"] != members or ep["relaxed"] != relaxed:
            self.episode = {"members": members, "relaxed": set(relaxed), "phase": "base", "base": rate,
                            "at": None, "below_since": None, "slow": None}
            return
        armed = None
        if self.status is not None:
            try:
                armed = self.status()
            except Exception as e:
                self._warn("status", "feeder 상태 조회 실패(%r) — 이행 후퇴 판정을 건너뛴다" % (e,))
        if armed is None:
            return
        if ep["phase"] == "base":
            if any(armed.get(t) is False for t in relaxed):
                ep.update(phase="relaxed", at=now, below_since=None)
            else:
                ep["base"] = rate     # 아직 해제 전 — 기준선을 최신 창으로 갱신함
            return
        if ep["phase"] == "verify":
            if any(armed.get(t) is False for t in relaxed):
                ep["at"] = None       # 아직 되돌려지지 않음
                return
            if ep["at"] is None:
                ep["at"] = now
            if now - ep["at"] < WINDOW_S + 1.0:
                return                # 되돌린 뒤의 값으로 창이 채워질 때까지 대기
            hurt = [(t, v, rate.get(t)) for t, v in ep["slow"].items()
                    if rate.get(t) and v < (1.0 - FULFILL_DROP) * rate[t]]
            if hurt:
                t, v, r2 = hurt[0]
                self.blocked = members
                self.episode = None
                self.log("이행 후퇴 확정 — %s 의 커널 발사율이 풀려 있을 때 %.0f/s, 되돌리니 %.0f/s(%.0f %%). "
                         "이 조합(%s)에는 다시 풀지 않는다" % (t, v, r2, v / r2 * 100, sorted(members)))
            else:
                self.log("이행 후퇴 취소 — 되돌려도 빨라지지 않았다(풀림 %s → 되돌림 %s /s). 풀기와 무관한 감속으로 보고 "
                         "다시 풀 수 있게 한다" % ({t: round(v) for t, v in ep["slow"].items()}, {t: round(v) for t, v in rate.items()}))
                ep.update(phase="base", base=rate, at=None, below_since=None, slow=None)
            return
        # phase == relaxed
        if now - ep["at"] < WINDOW_S:
            return                    # 해제 뒤의 값으로 창이 채워질 때까지 대기
        low = {t: rate[t] for t in rate if ep["base"].get(t) and rate[t] < (1.0 - FULFILL_DROP) * ep["base"][t]}
        if not low:
            ep["below_since"] = None
        elif ep["below_since"] is None:
            ep["below_since"] = now
        elif now - ep["below_since"] >= WINDOW_S:
            t = min(low, key=lambda x: low[x] / ep["base"][x])
            self.log("이행 의심 — %s 의 커널 발사율이 풀기 전 %.0f/s → %.0f/s(%.0f %%, %.0f s 지속). 되돌려 놓고 확인한다"
                     % (t, ep["base"][t], low[t], low[t] / ep["base"][t] * 100, now - ep["below_since"]))
            ep.update(phase="verify", at=None, slow=low, below_since=None)


def feeder_armed(url):
    def f():
        with urllib.request.urlopen(url + "/feeder/status", timeout=1.5) as r:
            d = json.load(r)
        return {n: bool(t.get("armed")) for n, t in d.get("tenants", {}).items()}
    return f


# ── 누적 분류(--mode cumulative) ───────────────
GATE_S = 3.0


def trace_stats(path):
    """(커널수, 경과초) — 첫/마지막 K 줄의 타임스탬프."""
    n, t0, t1 = 0, None, None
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
    best, bt = None, -1
    for p in glob.glob(os.path.join(d, "trace.*.txt")):
        try:
            sz = os.stat(p).st_size
        except OSError:
            continue
        if sz > bt:
            bt, best = sz, p
    return best


def scan_once_cumulative(sockdir, log):
    from profiler.kernel_class.classify import summarize
    n_written = 0
    for d in sorted(glob.glob(os.path.join(sockdir, "*"))):
        if not os.path.isdir(d):
            continue
        tenant = os.path.basename(d)
        tr = newest_trace(d)
        if tr is None:
            continue
        n, el = trace_stats(tr)
        if el < GATE_S or n < GATE_KERNELS:
            continue
        try:
            r = summarize(tr, tenant, workload_type=None)
        except Exception as e:
            log("%s 분류 실패: %s: %s" % (tenant, type(e).__name__, e))
            continue
        cls = r["classification"]
        tmp = os.path.join(d, ".obs_class.tmp")
        with open(tmp, "w") as f:
            f.write(cls)
        os.replace(tmp, os.path.join(d, "obs_class"))
        log("%.2f\t%s\t%s\tconf=%s\tcm=%s\tn=%d\tel=%.2f"
            % (time.time(), tenant, cls, r["confidence"], r["compute_memory_ratio"], n, el))
        n_written += 1
    return n_written


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sock-dir", default="/var/lib/kraken/socks")
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--log", default=os.environ.get("KRAKEN_SCAN_LOG", "/tmp/kraken_scan_loop.log"))
    ap.add_argument("--duration", type=float, default=0)
    ap.add_argument("--feeder-url", default=os.environ.get("KRAKEN_CTRL", "http://127.0.0.1:8090"))
    ap.add_argument("--mode", default="window", choices=["window", "cumulative"],
                    help="window = 상주판(집계 기록 · 최근 창). cumulative = 이전 누적 분류(재현용)")
    a = ap.parse_args()
    state = {"lg": open(a.log, "a")}

    def log(line):
        lg = state["lg"]
        lg.write(line + "\n")
        lg.flush()
        print("[scan] " + line, flush=True)
        # 로그가 LOG_MAX 를 넘으면 .1 로 넘기고 새로 생성함
        try:
            if lg.tell() > LOG_MAX:
                lg.close()
                os.replace(a.log, a.log + ".1")
                state["lg"] = open(a.log, "a")
                state["lg"].write("# rotated — 앞부분은 %s.1\n" % a.log)
        except OSError:
            pass

    log("# START mode=%s sock=%s window=%ss gate_kernels=%d theta=%s interval=%ss"
        % (a.mode, a.sock_dir, WINDOW_S, GATE_KERNELS, THETA, a.interval))
    sc = Scanner(a.sock_dir, log, status_fn=feeder_armed(a.feeder_url), interval=a.interval)
    t0 = time.time()
    beat = 0
    try:
        while True:
            s0 = time.time()
            if a.mode == "cumulative":
                scan_once_cumulative(a.sock_dir, log)
            else:
                res = sc.scan()
                beat += 1
                if beat >= max(1, int(60.0 / a.interval)):      # 1분마다 하트비트(변화가 없어도 출력)
                    beat = 0
                    print("[scan] 하트비트: 작업 %d개 · 판정 통과 %d개 · 스캔 %.0f ms · 라벨 %s"
                          % (res["live"], res["passed"], (time.time() - s0) * 1000,
                             {t: l for t, l in res["labels"].items()}), flush=True)
            if a.duration and time.time() - t0 > a.duration:
                break
            time.sleep(max(0.0, a.interval - (time.time() - s0)))
    finally:
        log("# END")
        state["lg"].close()


if __name__ == "__main__":
    main()
