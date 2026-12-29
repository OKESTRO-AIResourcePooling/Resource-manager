#!/usr/bin/env python3
"""AI Agent — 관측 · 해석 · 권고

  - 몫 · 배율 · 모드를 변경하지 않음. 관측(/metrics · /capacity) → 규칙 판정 → 근거 문장까지 수행함
  - 적용 경로는 구조만 두고(Applier, 기본 꺼짐) 호출하지 않음

설계 원칙:
  · 판정 = 규칙 — 같은 입력에 같은 결과를 내고 근거를 제시할 수 있게 함
  · 문장 = LLM  — 생성에 실패해도 권고는 템플릿으로 출력됨 (폴백)

입력은 기존 관측 경로만 사용함 (/metrics, /capacity).

usage:
  advisor.py --goal throughput            # 1회 판정 후 종료
  advisor.py --goal latency --watch       # 주기 판정 (기본 15s — Prometheus 스크레이프 주기)
  advisor.py --goal placement --llm off   # 템플릿만
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request

# ── 판정 임계 (측정 근거가 있는 값만 사용) ──────────
TH = {
    # 간섭 구역 임계 — /capacity interference_hint 와 같은 값
    "zone_transition": 1.00,
    "zone_contended": 1.40,
    # 배율 1.35 기준선: 활용률 76.2%, 개별 유지율 62.6%, p95 1.77x
    "util_live_pct": 76.2,
    "retention_live": 0.626,
    "p95_ratio_live": 1.77,
    # Feedback 개입 효과(할당 배율 1.35): 60 LSU 서비스(decode)가 실행 중일 때 178 LSU 배치가 추가된 경우의
    #   서비스 속도 ÷ 단독 속도. (개입 없음, 개입 있음) — 메모리 대역폭 배치 · prefill 배치
    "fb_membw": (0.06, 0.38),
    "fb_prefill": (0.04, 0.45),
    # 소형 요청의 LSU 하한은 모델마다 다르므로 고정값을 두지 않음
    #   (최소 LSU = ceil(모델 VRAM MB ÷ mb_per_lsu) 로 요청자가 계산함)
}

# 조절 축 → 적용 등급
AXES = {
    "time_share":  ("즉시",   "/feeder/ratios — 임대 기반"),
    # 우선순위는 시간 게이트와 연동됨
    "priority":    ("즉시",   "annotation kraken.keti.re.kr/priority 또는 HTTP /priority — 급함은 크레딧이 "
                              "떨어져도 충전 1주기(10 ms)분까지 빌려 지나간다"),
    # Feedback 은 DaemonSet 의 사이드카이며, 개입 여부는 env KRAKEN_FEEDBACK 으로 정함(롤아웃 필요)
    "feedback":    ("재기동", "feedback 사이드카 env KRAKEN_FEEDBACK(DS 롤아웃)"),
    "gate_layout": ("즉시",   "class 선언 또는 분석기 관측 → 와이어러 쌍 판정, 2초 폴링"),
    "overcommit":  ("재기동", "카탈로그 + DS 재기동(143)"),
    "mps_space":   ("재기동", "스폰 시 고정 — 런타임 재설정 REJECT"),
    "redist":      ("재기동", "KRAKEN_REDIST env, 모듈 로드 시 1회 읽기"),
    "time_wc":     ("재기동", "KRAKEN_TIME_WC env(plugin · controller 같은 값) — 파드 단위로는 BLESS_TIME_WC"),
    "placement":   ("외부",   "스케줄러 소관 — 우리가 적용할 수 없다"),
}

CTRL = os.environ.get("KRAKEN_CTRL", "http://127.0.0.1:8090")
# 수집 주기 = Prometheus 기본 스크레이프 주기 15s (같은 소스를 같은 주기로 조회)
POLL_S = float(os.environ.get("KRAKEN_AGENT_POLL_S", "15"))


SOCK_DIR = os.environ.get("KRAKEN_SOCK_DIR", "/var/lib/kraken/socks")
OBS_MAX_AGE_S = 6.0      # 분석 결과의 유효 시간 — 와이어러(obsMaxAge)와 같은 값
_OBS2CLS = {"COMPUTE_BOUND": "compute", "MEMORY_BOUND": "memory"}


def _analysis(tenant):
    """상주 분석기(scan_loop)의 최근 판정. 없거나 유효 시간이 지났으면 None."""
    p = os.path.join(SOCK_DIR, tenant, "obs_meta.json")
    try:
        if time.time() - os.stat(p).st_mtime > OBS_MAX_AGE_S:
            return None
        with open(p) as f:
            m = json.load(f)
    except (OSError, ValueError):
        return None
    return {k: m.get(k) for k in ("classification", "cm", "gate", "period_s", "gpu_mem_peak_mb", "note")}


class ObserveError(Exception):
    """수집 실패 — 판정을 중단함. 이전 상태로 권고하지 않음."""


def _get(path, parse):
    try:
        with urllib.request.urlopen(CTRL + path, timeout=5) as r:
            if r.status != 200:
                raise ObserveError("%s HTTP %s" % (path, r.status))
            return parse(r.read().decode())
    except ObserveError:
        raise
    except Exception as e:
        raise ObserveError("%s 수집 실패: %r" % (path, e))


def parse_metrics(text):
    """Prometheus text → {계열: [(labels, value)]}. 형식 오류는 수집 실패로 처리함."""
    out = {}
    for ln in text.splitlines():
        ln = ln.strip()
        if not ln or ln.startswith("#"):
            continue
        try:
            head, val = ln.rsplit(" ", 1)
            name, _, lbl = head.partition("{")
            labels = {}
            for part in lbl.rstrip("}").split(","):
                if "=" in part:
                    k, _, v = part.partition("=")
                    labels[k.strip()] = v.strip().strip('"')
            out.setdefault(name, []).append((labels, float(val)))
        except Exception as e:
            raise ObserveError("metrics 형식 오류: %r (%s)" % (e, ln[:60]))
    if not out:
        raise ObserveError("metrics 응답이 비어 있다")
    return out


def observe():
    """현재 상태. 값이 없는 항목은 None (0 으로 채우지 않음)."""
    m = _get("/metrics", parse_metrics)
    cap = _get("/capacity", json.loads)
    dev = cap["devices"][0]
    c = dev["capacity"]

    def one(name):
        v = m.get(name)
        return v[0][1] if v else None

    slices = []
    for s in dev.get("slices", []):
        slices.append({
            "tenant": s["tenant"],
            "contract": s.get("contract_time_ratio"),      # 계약값
            "applied": s.get("time_ratio"),
            "mem_mb": s.get("mem_mb"),
            "armed": s.get("armed"),
            "lsu_req": round((s.get("time_ratio") or 0) * c["physical_lsu"]),
        })
    # 보호 대상 선언 — watcher 가 기록한 class 파일이 /metrics 라벨로 전달됨
    cls = {}
    for labels, _ in m.get("kraken_slice_compute_pct", []):
        if labels.get("class"):
            cls[labels["tenant"]] = labels["class"]
    for s in slices:
        s["class"] = cls.get(s["tenant"])                  # 선언 없으면 None
        s["analysis"] = _analysis(s["tenant"])             # 분석기 판정(없으면 None)
        # 배치 판단에 사용하는 성격 = 선언, 선언이 없으면 관측(와이어러 effectiveClass 와 같은 순서)
        s["class_eff"] = s["class"] or _OBS2CLS.get((s["analysis"] or {}).get("classification"))
    try:                                                   # 상시 기능의 스위치 상태 — 조회 실패 시 None
        fs = _get("/feeder/status", json.loads)
        sw = {"redist": (fs.get("redist") or {}).get("on"), "time_wc": fs.get("time_wc")}
    except ObserveError:
        sw = {"redist": None, "time_wc": None}

    st = {
        "ts": round(time.time(), 3),
        "node": cap["node"],
        "physical_lsu": c["physical_lsu"],
        "advertised_lsu": c["advertised_lsu"],
        "overcommit_factor": c["overcommit_factor"],
        "allocation_ratio": c["allocation_ratio"],
        "interference_zone": one("kraken_node_interference_zone"),
        "npu_cores_available": one("kraken_node_npu_cores_available"),
        "mb_per_lsu": (dev.get("memory") or {}).get("mb_per_lsu"),
        "slices": slices,
        "n_slices": len(slices),
        "declared": {s["tenant"]: s["class"] for s in slices if s["class"]},
        # 이종 조합 판단은 선언 + 관측으로, 보호 대상 작업은 선언으로만 정함
        "observed": {s["tenant"]: s["class_eff"] for s in slices if not s["class"] and s["class_eff"]},
        "has_victim": any(s["class_eff"] == "memory" for s in slices),
        "has_aggressor": any(s["class_eff"] == "compute" for s in slices),
        "victim_declared": any(s["class"] == "memory" for s in slices),
        "switches": sw,
        # 활용률은 측정값이므로 관측으로 얻을 수 없음 — 추정하지 않음
        "utilization_pct": None,
    }
    return st


# ── 판정 (규칙) ─────────────────────────────────────────────
STRATEGIES = {
    "contract":   "계약 준수",
    "throughput": "총량 우선",
    "latency":    "지연 보호",
    "placement":  "배치 권고",
}


def decide(st, goal):
    """상태 × 목표 → (전략, 근거 리스트, 조치 리스트). 근거가 없으면 계약 준수."""
    ev, act = [], []
    ar = st["allocation_ratio"]
    zone = st["interference_zone"]
    hetero = st["has_victim"] and st["has_aggressor"]

    if st["n_slices"] == 0:
        ev.append(("배치 없음", "슬라이스 0개 — 조절할 대상이 없다"))
        return "contract", ev, act

    if goal == "placement":
        # 직접 적용할 수 없는 축 — 권고 자체가 결과물
        if hetero:
            ev.append(("이종 조합 성립",
                       "연산·대역폭 선언이 함께 있음 → Colocation 이득 구간 "
                       "(0.72→1.09, · 구 하네스, gpu-node-01 재측정 전)"))
            act.append(("이 조합을 같은 노드에 유지 권고", AXES["placement"]))
        else:
            ev.append(("동종 조합",
                       "같은 성격끼리 묶여 있음 → 이종 조합으로 섞으면 이득 구간에 들어간다"))
            act.append(("이종 작업과 섞어 배치 권고", AXES["placement"]))
        # 소형 요청의 하한은 모델 VRAM 에 따라 달라지고 Agent 는 이를 관측할 수 없으므로 산식만 안내함
        if st.get("mb_per_lsu"):
            ev.append(("메모리 몫 산식",
                       "파드 메모리 몫 = 요청 LSU × %.1f MB. 최소 LSU = ceil(모델 VRAM MB ÷ %.1f) "
                       "(규격 v3 — 모델 VRAM 은 실행 중 최대 할당량)"
                       % (st["mb_per_lsu"], st["mb_per_lsu"])))
        return "placement", ev, act

    if zone is not None and zone >= 2:
        ev.append(("간섭 구역 2",
                   "총 할당률 %.3f ≥ %.2f — 경합 구간(임계)"
                   % (ar, TH["zone_contended"])))
    elif zone == 1:
        ev.append(("간섭 구역 1",
                   "총 할당률 %.3f — 전이 구간(%.2f~%.2f)"
                   % (ar, TH["zone_transition"], TH["zone_contended"])))
    else:
        ev.append(("간섭 구역 0",
                   "총 할당률 %.3f < %.2f — 경합 없음" % (ar, TH["zone_transition"])))

    if goal == "latency":
        if st["victim_declared"]:
            ev.append(("지켜줄 작업 선언 있음",
                       "class=memory 선언: %s"
                       % [t for t, c in st["declared"].items() if c == "memory"]))
            ev.append(("Feedback 개입 효과 실측",
                       "무거운 배치(178 LSU)가 들어왔을 때 서비스 속도(단독 대비) %.0f~%.0f %% → %.0f~%.0f %%, "
                       "배치 처리량 약 −30 %% (배율 1.35)"
                       % (TH["fb_prefill"][0] * 100, TH["fb_membw"][0] * 100, TH["fb_membw"][1] * 100, TH["fb_prefill"][1] * 100)))
            act.append(("④ Feedback 개입 — 지켜줄 작업의 지연이 기준의 1.7배를 2 s 넘게 넘으면 aggressor를 조인다",
                        AXES["feedback"]))
            act.append(("지켜줄 작업에 우선순위 상향", AXES["priority"]))
            if hetero:
                act.append(("이종 조합이므로 게이트 배치는 그대로 두면 victim이 풀린다"
                            " (relaxedDecision 자동)", AXES["gate_layout"]))
            return "latency", ev, act
        ev.append(("지켜줄 작업 선언 없음",
                   "class=memory 선언이 없어 ④가 보호 대상을 정할 수 없다 "
                   "(라벨 폴백은 하네스 obs 경로 — K18 소관)"))
        return "contract", ev, act

    if goal == "throughput":
        sw = st.get("switches") or {}
        on = [n for n, k in (("유휴 편승", "time_wc"), ("유휴 재분배", "redist")) if sw.get(k)]
        off = [(n, k) for n, k in (("유휴 편승", "time_wc"), ("유휴 재분배", "redist")) if sw.get(k) is False]
        for n, k in off:
            act.append(("%s 켜기 — 게이트 때문에 노는 GPU 시간을 되찾는다" % n, AXES[k]))
        if hetero:
            src = "분석기 관측 %s" % st["observed"] if st.get("observed") else "선언"
            # 수치 = prefill + decode(89 + 89 LSU)의 단독 대비 처리량 합
            if st["victim_declared"]:
                ev.append(("이종 조합 성립 · 지켜줄 작업 선언 있음",
                           "연산 · 메모리 집약이 함께 있음(%s) — memory 로 선언한 작업의 게이트가 풀려 그 작업이 "
                           "우선이다(단독 대비 79 %%, 상대 31 %%, 합 1.10)" % src))
                if sw.get("time_wc"):
                    act.append(("총량이 더 중요하면 memory 선언을 뺀다 — 유휴 편승에 맡기면 합 1.23, 둘 다 계약 이상",
                                AXES["gate_layout"]))
            elif sw.get("time_wc"):
                ev.append(("이종 조합 성립",
                           "연산 · 메모리 집약이 함께 있음(%s) — 게이트를 건 채 유휴 편승으로 함께 돈다(합 0.76 → 1.23)" % src))
                act.append(("이 조합 유지", AXES["gate_layout"]))
            else:
                ev.append(("이종 조합 성립",
                           "연산 · 메모리 집약이 함께 있음(%s) — memory 쪽 게이트가 자동으로 풀린다(합 0.76 → 1.14)" % src))
                act.append(("이 조합 유지 — 게이트 완화는 와이어러가 자동으로 한다", AXES["gate_layout"]))
            return "throughput", ev, act
        if off:
            ev.append(("상시 기능 꺼짐", "%s 이(가) 꺼져 있다" % " · ".join(n for n, _ in off)))
            return "throughput", ev, act
        if zone is not None and zone >= 2:
            ev.append(("동종 + 경합 구간",
                       "게이트를 풀 이종 근거가 없다. 배율 %.2f에서 개별 유지율 "
                       "%.1f%%·p95 %.2f×가 이미 대가"
                       % (st["overcommit_factor"], TH["retention_live"] * 100,
                          TH["p95_ratio_live"])))
            return "contract", ev, act
        ev.append(("동종 조합·경합 전 구간",
                   "총 할당률 %.3f (구역 %s) — 같은 성격끼리라 게이트를 풀 근거는 없다. "
                   "%s" % (ar, "없음" if zone is None else int(zone),
                           ("노는 GPU 시간은 %s 이(가) 이미 메우고 있다 — 더 할 조절이 없다" % " · ".join(on))
                           if on else "상시 기능의 상태를 읽지 못했다")))
        return "contract", ev, act

    if goal == "fair":
        drift = [s for s in st["slices"]
                 if s["contract"] is not None and s["applied"] is not None
                 and abs(s["applied"] - s["contract"]) > 1e-6]
        if drift:
            ev.append(("계약값·적용값 불일치",
                       "%s — 적용값이 계약과 다르다(④·적응형 개입 중, 임대 만료 시 "
                       "자동 복귀 — 시험)"
                       % [(s["tenant"], s["applied"], s["contract"]) for s in drift]))
            act.append(("개입 해제 시 계약값 복귀 확인 — 임대가 이미 보장한다",
                        AXES["time_share"]))
        else:
            ev.append(("계약 이행 중", "모든 슬라이스의 적용값 = 계약값"))
        return "contract", ev, act

    return "contract", ev, act


# ── 근거 문장 ──────────────────────────────────────────────
def render_template(st, strat, ev, act):
    """LLM 없이 생성되는 권고 — 기준 출력이며 LLM 은 문장만 다듬음."""
    lines = [
        "[권고] %s (목표 기준 판정)" % STRATEGIES[strat],
        "  상태: 슬라이스 %d개 · 총 할당률 %.3f · 간섭 구역 %s · 배율 %.2f(광고 %d LSU)"
        % (st["n_slices"], st["allocation_ratio"],
           "없음" if st["interference_zone"] is None else int(st["interference_zone"]),
           st["overcommit_factor"], st["advertised_lsu"]),
    ]
    for k, v in ev:
        lines.append("  근거: %s — %s" % (k, v))
    if act:
        for a, (grade, how) in act:
            lines.append("  조치: %s [적용 등급: %s · %s]" % (a, grade, how))
    else:
        lines.append("  조치: 없음 — 현 상태 유지가 계약 준수다")
    return "\n".join(lines)


def render_llm(text, model_dir, threads, cores):
    """문장만 LLM 으로 생성하고 판정은 넘기지 않음. 실패하면 None → 템플릿이 그대로 사용됨."""
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "llm_phrase.py")
    cmd = []
    if cores:
        cmd += ["taskset", "-c", cores]        # 코어 고정 — 워크로드 영향 최소화
    cmd += [sys.executable, script, "--model", model_dir, "--threads", str(threads)]
    env = dict(os.environ)
    env["CUDA_VISIBLE_DEVICES"] = ""            # GPU 사용 안 함 — 자원 풀에 영향 없음
    env["HF_HUB_OFFLINE"] = "1"
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, input=text, capture_output=True, text=True,
                           timeout=120, env=env)
    except Exception as e:
        return None, 0.0, "실행 실패: %r" % (e,)
    dt = time.monotonic() - t0
    if p.returncode != 0:
        return None, dt, (p.stderr or "").strip()[-200:]
    return p.stdout.strip(), dt, ""


# ── 적용 경로 (구조만 — 호출하지 않음) ───────────────────────────
class Applier:
    """적용 단계. 기본 꺼짐.

    승인 단계를 추가할 자리: approve(rec) → apply(rec) 순서.
    전제: 시간 몫 적용은 /feeder/ratios 임대를 사용하므로 Agent 가 중단되면 계약값으로 자동 복귀함.
    이 전제가 유지될 때만 적용 기능을 추가할 수 있음.
    """

    def __init__(self, enabled=False):
        self.enabled = enabled          # 기본 꺼짐
        self.applied = []

    def approve(self, rec):
        """사람 승인 단계 — 미구현 (현재 범위는 권고까지)."""
        raise NotImplementedError("승인 단 미구현 — 2차년도는 권고까지다")

    def apply(self, rec):
        """적용 단계 — 미구현. 적용 등급이 '즉시'인 조치만 대상."""
        raise NotImplementedError("적용 미구현 — 2차년도는 권고까지다")


def advise(goal, llm_mode, model_dir, threads, cores):
    st = observe()                       # 실패 시 ObserveError → 호출자가 중단
    strat, ev, act = decide(st, goal)
    template = render_template(st, strat, ev, act)
    rec = {"ts": st["ts"], "goal": goal, "strategy": strat,
           "strategy_ko": STRATEGIES[strat],
           "evidence": [{"key": k, "detail": v} for k, v in ev],
           "actions": [{"what": a, "grade": g, "how": h} for a, (g, h) in act],
           "state": st, "text": template, "text_source": "template",
           "llm_ms": None, "llm_error": None}
    if llm_mode == "on":
        out, dt, err = render_llm(template, model_dir, threads, cores)
        rec["llm_ms"] = round(dt * 1000, 1)
        if out:
            rec["text"] = out
            rec["text_source"] = "llm"
        else:
            rec["llm_error"] = err or "생성 실패"
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--goal", default="throughput",
                    choices=["throughput", "latency", "fair", "placement"])
    ap.add_argument("--watch", action="store_true")
    ap.add_argument("--interval", type=float, default=POLL_S)
    ap.add_argument("--llm", default="off", choices=["on", "off"])
    ap.add_argument("--model", default=os.environ.get(
        "KRAKEN_AGENT_MODEL", "Qwen/Qwen3-1.7B"))
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--cores", default="40-47",
                    help="taskset 코어 고정 범위 — 워크로드 발사율 보호")
    ap.add_argument("--log", default="")
    # ── 상주(사이드카) 운용 옵션 ────────────────────────────────────────
    #   (ㄱ) --latest    최근 권고를 파일로 제공함(컨트롤러 GET /agent/advice)
    #   (ㄴ) --goal-file 재시작 없이 목표를 변경함
    #   (ㄷ) --on-change 판정이 바뀔 때만 이력에 기록함. 그 밖의 주기는 표준 출력에 하트비트 한 줄만 출력함
    ap.add_argument("--latest", default="",
                    help="최근 권고 1건을 이 파일에 원자적으로 쓴다(매 주기 갱신)")
    ap.add_argument("--goal-file", default="",
                    help="있으면 매 주기 이 파일의 목표(한 단어)를 읽는다")
    ap.add_argument("--on-change", action="store_true",
                    help="판정이 바뀔 때만 이력(--log)에 적는다. 그 밖의 주기는 하트비트 한 줄")
    ap.add_argument("--emit-events", action="store_true",
                    help="판정이 바뀌면 K8s Event(AgentAdvice)를 컨트롤러 경유로 낸다")
    a = ap.parse_args()

    lgf = [open(a.log, "a") if a.log else None]

    def put(rec):
        """이력 한 줄 기록. 16 MB 를 넘으면 .1 로 넘기고 새로 생성함."""
        f = lgf[0]
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        if f.tell() > 16 * 1024 * 1024:
            f.close()
            os.replace(a.log, a.log + ".1")
            lgf[0] = open(a.log, "a")

    goals = ("throughput", "latency", "fair", "placement")
    warned_goal = [None]

    def cur_goal():
        if not a.goal_file:
            return a.goal
        try:
            g = open(a.goal_file).read().strip()
        except OSError:
            return a.goal                 # 파일 없음 = 기본 목표
        if g in goals:
            return g
        if warned_goal[0] != g:           # 알 수 없는 목표는 경고 후 기본 목표 사용
            warned_goal[0] = g
            print("[agent][경고] 목표 파일 %s 의 값 %r 은 모르는 목표다(%s) → 기본 목표 %s 사용"
                  % (a.goal_file, g, "|".join(goals), a.goal), flush=True)
        return a.goal

    def write_latest(obj):
        if not a.latest:
            return
        tmp = a.latest + ".tmp"
        try:
            with open(tmp, "w") as f:
                json.dump(obj, f, ensure_ascii=False)
            os.replace(tmp, a.latest)     # 원자적 교체 — 읽는 쪽이 불완전한 파일을 보지 않게 함
        except OSError as e:
            print("[agent][경고] 최근 권고 파일 기록 실패 %s: %r" % (a.latest, e), flush=True)

    def signature(rec):
        """판정 변화의 기준 = 목표 · 전략 · 근거 종류 · 조치 · 대상 구성."""
        st = rec["state"]
        return (rec["goal"], rec["strategy"],
                tuple(e["key"] for e in rec["evidence"]),
                tuple(x["what"] for x in rec["actions"]),
                st["n_slices"], tuple(sorted(st["declared"].items())),
                st["interference_zone"])

    def emit(rec):
        print(rec["text"], flush=True)
        if lgf[0]:                            # 판정 이력 — 권고 시점 · 내용 · 근거
            put(rec)

    def emit_event(rec):
        body = {"reason_kind": "AgentAdvice", "tenant": "agent",
                "detail": "goal=%s strategy=%s slices=%d actions=%s"
                          % (rec["goal"], rec["strategy"], rec["state"]["n_slices"],
                             "; ".join(x["what"] for x in rec["actions"])[:160] or "없음")}
        try:
            req = urllib.request.Request(
                CTRL + "/feeder/mode_event", json.dumps(body).encode(),
                {"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=5) as r:
                out = json.loads(r.read().decode() or "{}")
            if not out.get("ok"):
                raise RuntimeError(out.get("error", "응답 ok=false"))
        except Exception as e:            # 발행에 실패해도 권고는 유지하고 경고를 남김
            print("[agent][경고] AgentAdvice 이벤트 발행 실패: %r (권고는 기록됨)" % (e,), flush=True)

    last_sig, since = None, time.time()
    while True:
        goal = cur_goal()
        try:
            rec = advise(goal, a.llm, a.model, a.threads, a.cores)
            sig = signature(rec)
            changed = sig != last_sig
            if changed:
                since = rec["ts"]
            rec["unchanged_since"] = round(since, 3)
            write_latest(rec)
            if changed or not a.on_change:
                emit(rec)
                if changed and a.emit_events:
                    emit_event(rec)
            else:
                print("[agent] %.0f 목표=%s 전략=%s 슬라이스=%d — 판정 변화 없음(%.0f s 째)"
                      % (rec["ts"], goal, rec["strategy"], rec["state"]["n_slices"],
                         rec["ts"] - since), flush=True)
            last_sig = sig
        except ObserveError as e:
            # 수집 실패 시 권고를 중단함 (이전 상태로 권고하지 않음)
            msg = "[권고 중단] 관측 수집 실패: %s — 판정하지 않는다(옛 상태로 권고 금지)" % e
            print(msg, flush=True)
            halted = {"ts": round(time.time(), 3), "goal": goal,
                      "error": str(e), "halted": True}
            write_latest(halted)          # 이전 권고가 최근 권고로 남지 않도록 덮어씀
            if lgf[0] and (last_sig != "halted" or not a.on_change):
                put(halted)
            last_sig = "halted"
            if not a.watch:
                return 2
        if not a.watch:
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())
