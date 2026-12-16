"""비율 결정 엔진 v1 — LSU 요청 → (space_ratio, time_ratio) 분해.

역할: required_ratio r(= 요청 LSU / 디바이스 LSU 용량)과 외부 분류 결과를 받아
s × t ≥ r 을 만족하는 (space_ratio, time_ratio)를 규칙 기반으로 결정함.
v1 = 규칙 + residual 클리핑까지 (성능 모델 스코어링 · bandit 방식은 미구현).

원칙:
  · 분류는 항상 외부 입력 — 엔진이 트레이스에서 다시 유도하지 않음
    (배치 크기에 따라 분류가 바뀌므로 재분류는 kernel_class / phase_online 이 담당)
  · 비대칭 축: space 는 프로세스 시작 시점에만 결정 가능(CUDA exec affinity 는 실행 중 재설정 불가),
    time 은 실행 중 조정 가능(time_add 소켓). 결과의 space_axis / time_axis 필드로 구분
  · 적용 시 BLESS_LIMIT_PCT 를 항상 명시 설정 (bless_limit_pct() 헬퍼) — 미설정이면 libbless 기본 50% 캡 적용
"""

import math

# 후보 이산화 격자 — v1 잠정값 (0.1 단위 10개). 디바이스 정합 이산화(SM 단위 등)는 이후 과제
GRID = [round(0.1 * k, 1) for k in range(1, 11)]

# 부동소수 경계 비교 여유 (0.1 격자 산술 오차 흡수용 — 물리 의미 없음)
EPS = 1e-9

# 축 선호 근거:
#   COMPUTE_BOUND → 큰 s: compute 워크로드는 처리량이 SM 비율에 거의 선형으로 비례함
#   MEMORY_BOUND  → 작은 s: memory-bound 는 SM 증가 이득이 체감되므로 남는 SM 을 compute 파트너에 양보함
#   MIXED / UNKNOWN / 저신뢰 → 중립: √r (s = t 균형점 — 선호 근거가 없을 때의 기본값)
CLASS_COMPUTE = "COMPUTE_BOUND"
CLASS_MEMORY = "MEMORY_BOUND"

# 런치 상한: 절대 grant rate 가 약 180 launch/s 에 가까우면 시간 분할이 0.5 로 포화됨
#   v1 은 검사하지 않음 (자리만 예약)
LAUNCH_CEILING_PER_S = 180   # 측정 근사치. v1 미사용 (warnings 자리)

# BLESS_LIMIT_PCT 적용 규칙:
#   libbless 의 getenv 가드는 0 < v < 100 만 유효 — 100 은 제외되어 기본 50% 로 폴백함
#   따라서 full 은 99 로 매핑함
BLESS_PCT_MAX = 99
BLESS_PCT_MIN = 1


def decide(required_ratio, workload_class, free_sm_ratio=1.0,
           free_time_ratio=1.0, provisional=False, confidence="HIGH"):
    """(space_ratio, time_ratio) 결정 — v1 규칙.

    입력:
      required_ratio   r = 요청 LSU / 디바이스 LSU 용량 (0 < r ≤ 1)
      workload_class   kernel_class 분류 결과 (외부 입력)
      free_sm_ratio    호출자가 전달하는 residual (공간 축)
      free_time_ratio  호출자가 전달하는 residual (시간 축)
      provisional      catalog measured=false 디바이스면 True (전파)
      confidence       분류 신뢰도 ("LOW" 면 중립 선호로 강등)
    반환 dict (결정 근거를 함께 기록):
      feasible, space_ratio, time_ratio, effective_ratio(=s×t),
      space_axis("spawn-time"), time_axis("runtime-adjustable"),
      candidates_evaluated, rule_applied, provisional, reason,
      warnings{launch_ceiling: None}   # 자리 예약, v1 미검사
    """
    base = {
        "space_ratio": None, "time_ratio": None, "effective_ratio": None,
        # 비대칭 축: space=스폰 파라미터(재스폰 필요), time=런타임 조정
        "space_axis": "spawn-time (BLESS_LIMIT_PCT — 런타임 재설정 불가)",
        "time_axis": "runtime-adjustable (time_add 소켓)",
        "candidates_evaluated": 0, "rule_applied": None,
        "provisional": bool(provisional), "reason": None,
        "warnings": {"launch_ceiling": None},   # 약 180 launch/s — v1 미검사
    }

    r = float(required_ratio)
    if not (0.0 < r <= 1.0 + EPS):
        base.update(feasible=False,
                    reason=f"required_ratio={r} 범위 밖 (0<r≤1) — "
                           f"단일 디바이스 capacity 초과 요청")
        return base
    r = min(r, 1.0)

    # 1) 후보 이산화 + residual 클리핑: s ≥ r (→ t = r/s ≤ 1), s ≤ free_sm, t ≤ free_time 을 모두 만족하는 후보만 유지
    cands = []
    for s in GRID:
        if s + EPS < r or s > free_sm_ratio + EPS:
            continue
        t = r / s
        if t > 1.0 + EPS or t > free_time_ratio + EPS:
            continue
        # 소수 6자리 올림 — 내림이 생기면 s × t < r 로 불변식이 깨짐
        t_q = min(1.0, math.ceil(t * 1e6) / 1e6)
        cands.append((s, t_q))
    base["candidates_evaluated"] = len(cands)

    if not cands:
        base.update(feasible=False,
                    reason=f"생존 후보 0개 — r={r}, free_sm={free_sm_ratio}, "
                           f"free_time={free_time_ratio} 제약에서 s×t≥r 불가")
        return base

    # 2) 축 선호
    neutral = confidence == "LOW" or workload_class not in (CLASS_COMPUTE,
                                                            CLASS_MEMORY)
    if neutral:
        target = math.sqrt(r)
        best_d = min(abs(s - target) for s, _ in cands)
        pref = [c for c in cands if abs(c[0] - target) <= best_d + EPS]
        rule = (f"중립 √r={target:.3f} 근방 (class={workload_class}, "
                f"conf={confidence})")
    elif workload_class == CLASS_COMPUTE:
        s_max = max(s for s, _ in cands)
        pref = [c for c in cands if abs(c[0] - s_max) <= EPS]
        rule = "COMPUTE→큰 s (선형, 70/30 우대)"
    else:
        s_min = min(s for s, _ in cands)
        pref = [c for c in cands if abs(c[0] - s_min) <= EPS]
        rule = "MEMORY→작은 s (이득 체감)"

    # 3) 동률 시 best-fit: 배치 후 잔여 (free_sm − s) × (free_time − t) 최소
    #    (온라인 bin-packing best-fit — 잔여가 작을수록 다음 요청을 수용하기 유리함)
    if len(pref) > 1:
        pref.sort(key=lambda c: (max(0.0, free_sm_ratio - c[0])
                                 * max(0.0, free_time_ratio - c[1])))
        rule += " + best-fit 잔여 최소"
    s, t = pref[0]

    # residual 클리핑이 선호를 제한했는지 기록
    clipped = []
    if workload_class == CLASS_COMPUTE and s < 1.0 - EPS:
        clipped.append(f"free_sm={free_sm_ratio}")
    if t + EPS >= free_time_ratio and free_time_ratio < 1.0:
        clipped.append(f"free_time={free_time_ratio}")

    base.update(feasible=True, space_ratio=s, time_ratio=t,
                effective_ratio=round(s * t, 6),
                rule_applied=rule + (f" (클리핑: {', '.join(clipped)})"
                                     if clipped else ""),
                reason=f"r={r} → s={s}, t={t} (s×t={s*t:.3f} ≥ r)")
    return base


def decide_for_device(lsu_request, device_name, catalog, workload_class,
                      free_sm_ratio=1.0, free_time_ratio=1.0,
                      confidence="HIGH"):
    """catalog.json 항목에서 r 과 provisional 을 계산해 decide() 호출.

    catalog: lsu/catalog.json 파싱 dict. measured=false 디바이스는 provisional=True 를 결과에 전파함.
    """
    dev = catalog["devices"].get(device_name)
    if dev is None:
        return {**decide(0, workload_class), "feasible": False,
                "reason": f"catalog 에 없는 디바이스: {device_name!r} — "
                          f"default_lsu 추정은 v1 범위 밖 (임의값 금지)"}
    capacity = dev["lsu"]
    return decide(lsu_request / capacity, workload_class,
                  free_sm_ratio, free_time_ratio,
                  provisional=not dev.get("measured", False),
                  confidence=confidence)


def bless_limit_pct(space_ratio):
    """space_ratio → BLESS_LIMIT_PCT 값 (항상 명시 설정할 것).

    미설정 시 libbless 기본 50% 캡이 적용됨. 100 은 getenv 가드(0 < v < 100)에서 제외되므로 full 은 99.
    """
    pct = int(round(space_ratio * 100))
    return max(BLESS_PCT_MIN, min(BLESS_PCT_MAX, pct))
