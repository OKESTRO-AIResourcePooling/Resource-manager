"""페어링 예측 — 분류 v2 공간 지표 기반 조합 특성 · OC 앵커.

용도 한계: 이 예측은 비율 결정자가 아님
  - 이득의 원천은 봉투 완화(decide_pair 정책)이며, 본 모듈은 봉투 정책 선택 · 배치 판단에 쓰는
    보조 입력(조합 특성 카테고리 + 참고 앵커)만 제공함

규칙 (곱 단일 축):
  - 공간 경합(hetero_space_contended) ⇔ M측 wall_fill = device_fill × kernel_density ≥ WALL_FILL_HI
    (벽시계 전체에서 SM 을 실제로 점유하는 비율)
  - 임계 미만이면 이종 상보 — 공간 또는 시간에 여유가 있어 파트너가 들어갈 여지가 있음
  - 두 축을 각각 임계로 자르는 방식(AND)은 경계 근처 조합을 구분하지 못하므로 곱 기준을 사용함

임계 근거:
  - 측정 9개 조합에서 wall_fill 오름차순으로 OC 가 거의 단조 감소함
  - 상보군 최대(0.398)와 경합군 최소(0.415) 사이 중간점 ≈ 0.41 을 임계로 채택함
  - 예외(convnext 계열): 자기 유지율 손실이 wall_fill 에 드러나지 않으므로 CM_MIXED 보수 가드로 처리함

앵커 (카테고리 대표값 — 수치는 조합에 따라 다름):
  - 이종 상보 1.205 는 하한 성격이며, 신규 조합에서 이를 넘는 값이 측정됨
  - 신뢰할 산출물은 category 이며 expected_oc 는 참고값
지표 부재 시: available=False — 호출측은 v1 단독 동작 (기본값).
"""

from .engine import CLASS_COMPUTE, CLASS_MEMORY

# 앵커 (측정값)
ANCHOR_HETERO = 1.205            # 이종 (참고 하한 — 조합에 따라 더 높을 수 있음)
ANCHOR_HOMO_C = 0.945            # 동종 COMPUTE
ANCHOR_HOMO_M = 1.152            # 동종 MEMORY
ANCHOR_CONTENDED_FLOOR = 0.945   # 공간 경합 보수 하한 (측정값보다 낮게 둠 — 안전)

# 임계 (근거는 모듈 docstring)
WALL_FILL_HI = 0.41              # 경합 판정: fill × density (벽시계 SM 점유율)
# MIXED 경계 보수 가드: cm_ratio 가 이 구간에 있고 wall_fill 이 임계 미만이면 경합으로 보수 처리함
#   근거: convnext 계열 3건은 wall_fill 이 임계 미만이지만 측정 결과 모두 경합
#     (MEMORY 구간(LayerNorm/GELU)과 COMPUTE 구간(smem 사용이 큰 GEMM)의 이중 구조가 평균 fill 을 희석함)
#   구간 도출: 하단 0.45 = 상보 정답 최대 cm(0.414)과 오판 최소 cm(0.491)의 중간점
#              상단 0.66 = 오판 최대 cm(0.597)과 그 위 최근접 케이스(0.727)의 중간점 (잠정)
#   기존 정답 케이스 중 이 구간에 드는 것은 없음 → 기존 판정에 영향 없음
CM_MIXED_LO = 0.45
CM_MIXED_HI = 0.66
# 하위 호환 참고값 (2D AND — 이전 규칙, 비교용)
FILL_HI = 0.60
DENSITY_MIN = 0.5


def predict_pair(requests, self_pair_oc=None):
    """2-tenant 조합 특성 예측.

    입력:
    requests: [{name, workload_class, confidence?, device_fill?, kernel_density?}, ...]
      device_fill / kernel_density — 분류 v2 지표 (fill 부재 시 available=False)
      density 부재 시 보수적으로 처리 (경합 가정 — OC 를 낮게 추정하는 쪽이 배치에 안전)
    self_pair_oc — M측 자기 페어 측정 OC (있으면 경합 앵커로 사용)

    반환: {available, category, expected_oc, basis, fallback_reason}
    """
    out = {"available": False, "category": None, "expected_oc": None,
           "basis": None, "fallback_reason": None}
    if len(requests) != 2:
        out["fallback_reason"] = f"{len(requests)}-tenant — 예측은 2-tenant 한정"
        return out
    classes = sorted(q["workload_class"] for q in requests)
    if any(q.get("confidence", "HIGH") != "HIGH" for q in requests):
        out["fallback_reason"] = "분류 신뢰도 부족 — 예측 보류 (가드 계승)"
        return out

    if classes == [CLASS_COMPUTE, CLASS_COMPUTE]:
        out.update(available=True, category="homo_c", expected_oc=ANCHOR_HOMO_C,
                   basis="동종 C×C — 시험 앵커 0.945")
        return out
    if classes == [CLASS_MEMORY, CLASS_MEMORY]:
        out.update(available=True, category="homo_m", expected_oc=ANCHOR_HOMO_M,
                   basis="동종 M×M — 시험 앵커 1.152")
        return out
    if classes != sorted([CLASS_COMPUTE, CLASS_MEMORY]):
        out["fallback_reason"] = f"UNCERTAIN 포함 조합 (classes={classes}) — 예측 보류"
        return out

    mem = next(q for q in requests if q["workload_class"] == CLASS_MEMORY)
    fill = mem.get("device_fill")
    if fill is None:
        out["fallback_reason"] = ("M측 device_fill 부재 — v1 단독 동작 "
                                  "(하위호환 기본값)")
        return out
    try:
        fill = float(fill)
    except (TypeError, ValueError):
        out["fallback_reason"] = f"device_fill 형식 오류: {fill!r}"
        return out
    if not (0.0 <= fill <= 1.0):
        out["fallback_reason"] = f"device_fill 범위 밖: {fill}"
        return out

    density = mem.get("kernel_density")
    density_note = ""
    if density is None:
        density = 1.0        # 보수 처리: 밀도 미지 → 상한 가정 (경합 쪽 = OC 과소추정)
        density_note = " [density 부재 — 보수 취급]"
    else:
        density = float(density)
        if not (0.0 <= density <= 1.0):
            out["fallback_reason"] = f"kernel_density 범위 밖: {density}"
            return out

    wall_fill = fill * density
    contended = wall_fill >= WALL_FILL_HI

    # MIXED 경계 보수 가드 — cm_ratio 는 선택 입력 (부재 시 기존 동작)
    if not contended:
        cm = mem.get("cm_ratio")
        if cm is not None:
            try:
                cm = float(cm)
            except (TypeError, ValueError):
                cm = None
        if cm is not None and CM_MIXED_LO <= cm <= CM_MIXED_HI:
            anchor = (float(self_pair_oc) if self_pair_oc is not None
                      else ANCHOR_CONTENDED_FLOOR)
            out.update(
                available=True, category="hetero_space_contended",
                expected_oc=anchor,
                basis=f"이종 + M측 wall_fill {wall_fill:.3f} < {WALL_FILL_HI} "
                      f"이나 cm_ratio {cm:.3f} ∈ [{CM_MIXED_LO}, {CM_MIXED_HI}] "
                      f"MIXED 경계 — 보수 경합 취급 (시험: convnext 계열 3건 "
                      f"실측 전부 경합 1.079~1.085, 이중구조가 wall_fill 을 "
                      f"희석){density_note}")
            return out

    if contended:
        anchor = (float(self_pair_oc) if self_pair_oc is not None
                  else ANCHOR_CONTENDED_FLOOR)
        src = ("M측 자기페어 실측" if self_pair_oc is not None
               else "보수 하한(동종 앵커 최소)")
        out.update(available=True, category="hetero_space_contended",
                   expected_oc=anchor,
                   basis=f"이종이나 M측 wall_fill {wall_fill:.3f}"
                         f"(={fill:.3f}×{density:.3f}) ≥ {WALL_FILL_HI} — 벽시계 "
                         f"SM 점유(곱 규칙), 앵커={src}{density_note}")
        return out
    why = ("공간 여유" if fill <= 0.6 else "launch-bound(시간 여유)")
    out.update(available=True, category="hetero_complementary",
               expected_oc=ANCHOR_HETERO,
               basis=f"이종 + M측 wall_fill {wall_fill:.3f}"
                     f"(={fill:.3f}×{density:.3f}) < {WALL_FILL_HI} — {why}로 "
                     f"파트너 진입 여지 (곱 규칙), 앵커=시험 참고 하한"
                     f"{density_note}")
    return out
