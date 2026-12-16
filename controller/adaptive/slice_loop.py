#!/usr/bin/env python3
"""적응형 슬라이싱 — 관측 → 판단 → 예산 재설정 폐루프.

두 가지 상황을 서로 다른 방식으로 처리함:
  · 학습형(연산 집약): 예산을 모두 쓰고도 추가 사용이 필요함 → 예산을 늘림
  · 추론형(메모리 집약): 예산이 남는데 자리를 차지함 → 예산을 줄임

두 경우 모두 사용률이 100% 미만으로 보일 수 있어 사용률 하나로는 구분할 수 없으므로 두 축을 함께 사용함:
    usage  = charged_delta_us / 배정 예산(us)        (feeder.sample_occupancy)
    gate   = 게이트 전환 횟수 · 대기 시간            (libbless gate_stats)

  판정:
    usage 높음 + gate 대기 많음 → 예산 부족(학습형)   → ratio ↑
    usage 낮음 + gate 대기 적음 → 예산 과다(추론형)   → ratio ↓
    그 외                       → 유지

별도 프로세스이므로 실행하지 않으면 기존 동작에 영향 없음. closed_loop.py 와 같은 구조임.

임계값 근거:
  HIGH_USAGE 0.85 / LOW_USAGE 0.55
    할당률 100% → 120% 구간이 여유와 경합을 가르는 지점이며, 사용률로 환산하면 0.83~0.85 부근이 포화 시작임
    0.85 초과 = 추가 사용 필요, 0.55 미만 = 예산 여유. 두 임계 간격(0.30)을 넓게 두어 진동을 막음
  STEP 0.10, 상한 [0.5×, 1.5×]
    간섭 제어의 ratio 사다리(한 칸 0.2~0.3)보다 자주(1s) 조정하므로 한 칸을 0.10 으로 둠
    상한은 초기값의 ±50% — 이를 넘으면 배정 계약(LSU 요청량)과 차이가 커짐
  UP_HOLD 2 / DOWN_HOLD 3 (연속 관측 횟수)
    같은 방향 신호가 연속으로 와야 조정함. 줄이는 쪽에 더 많은 연속 관측을 요구해(2 vs 3) 왕복을 막음
"""
import argparse, json, os, time, urllib.request

HIGH_USAGE = 0.85
LOW_USAGE = 0.55
STEP = 0.10
BOUND_LO, BOUND_HI = 0.5, 1.5      # 초기 ratio 대비 배수 상한
UP_HOLD, DOWN_HOLD = 2, 3

_WARNED = set()


def _warn_once(key, msg):
    """경고 출력 — 같은 사유는 1회만."""
    if key not in _WARNED:
        _WARNED.add(key)
        print(f"[slice][경고] {msg}", flush=True)


def _get(url, timeout=3):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r)
    except Exception as e:
        _warn_once("get:" + url, f"조회 실패 {url} err={e!r} → 이번 주기 건너뜀")
        return None


def _post(url, body, timeout=3):
    try:
        req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status < 300
    except Exception as e:
        _warn_once("post:" + url, f"POST 실패 {url} err={e!r} → 조절이 반영되지 않는다")
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--feeder-url", default="http://localhost:8090")
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--duration", type=float, default=0, help=">0 이면 그 초 뒤 종료")
    ap.add_argument("--log", default=os.environ.get("KRAKEN_SLICE_LOG",
                                                    "/tmp/kraken_slice_loop.log"))
    ap.add_argument("--dry-run", action="store_true", help="판정만 하고 적용하지 않는다")
    ap.add_argument("--tag", default="")
    a = ap.parse_args()

    lg = open(a.log, "a")

    def log(*x):
        line = "\t".join(str(i) for i in x)
        lg.write(line + "\n"); lg.flush()
        print("[slice] " + line, flush=True)

    log(f"# START tag={a.tag} interval={a.interval}s high={HIGH_USAGE} low={LOW_USAGE} "
        f"step={STEP} bound=[{BOUND_LO},{BOUND_HI}] hold=up{UP_HOLD}/down{DOWN_HOLD} "
        f"dry_run={a.dry_run}")

    base_ratio = {}      # tenant → 초기 ratio (상한 계산 기준)
    cur_mult = {}        # tenant → 현재 배수
    streak = {}          # tenant → (방향, 연속 횟수)
    t_start = time.time()
    n_apply = 0
    # 사용률 분모는 실제 샘플 간격을 사용함
    #   - 루프 한 바퀴는 조회 2회 + sleep 이라 설정 간격(1.0s)보다 길므로, 설정값을 쓰면 usage 가 과대 계산됨
    #   - charged_delta 는 feeder 가 직전 샘플 이후 증가분으로 주므로 분모도 같은 구간이어야 함
    #   - 첫 샘플은 이전 시각이 없으므로 판정을 건너뜀 (feeder 도 첫 호출에는 delta 를 주지 않음)
    last_sample_t = None

    while True:
        if a.duration and time.time() - t_start > a.duration:
            log(f"# END applied={n_apply}")
            return

        st = _get(f"{a.feeder_url}/feeder/status")
        occ = _get(f"{a.feeder_url}/feeder/occupancy")
        if not st or not occ:
            time.sleep(a.interval); continue
        # occupancy 응답 직후를 샘플 시각으로 사용함 (조회 시간이 구간에 포함되지 않도록 delta 의 끝단에 맞춤)
        now_t = time.time()
        elapsed = None if last_sample_t is None else (now_t - last_sample_t)
        last_sample_t = now_t
        if elapsed is None:
            _warn_once("first", "첫 주기는 직전 샘플이 없어 판정을 건너뛴다(정상)")
            time.sleep(a.interval); continue
        if elapsed <= 0:
            time.sleep(a.interval); continue

        tenants = st.get("tenants", {})
        share = occ.get("observed_share", {}) or {}
        deltas = occ.get("charged_delta_us", {}) or {}
        if not tenants:
            time.sleep(a.interval); continue

        for name, t in tenants.items():
            if not t.get("armed"):
                continue
            r = float(t.get("ratio", 0)) or 0.0
            if r <= 0:
                continue
            base_ratio.setdefault(name, r / cur_mult.get(name, 1.0))
            cur_mult.setdefault(name, 1.0)

            # 사용률 = 실제 청구 시간 / 배정 예산(구간). target_share 가 배정 몫
            tgt = t.get("target_share")
            d = deltas.get(name)
            if tgt is None or d is None or tgt <= 0:
                continue
            # 구간 동안 배정된 시간(us) = target_share × 실제 경과 구간
            alloc_us = tgt * elapsed * 1e6
            usage = d / alloc_us if alloc_us > 0 else 0.0

            # 두 번째 축: 게이트 대기. occupancy 응답에 없으면 사용률만으로 판단하고 그 사실을 기록함
            gate_busy = occ.get("gate_wait", {}).get(name)
            if gate_busy is None:
                _warn_once("nogate", "gate_wait 미제공 → 사용률 단독 판정. "
                                     "libbless BLESS_GATE_METRICS=1 이 필요하다(D-2).")

            direction = 0
            if usage >= HIGH_USAGE and (gate_busy is None or gate_busy > 0):
                direction = +1      # 예산 부족 — 증가
            elif usage <= LOW_USAGE and (gate_busy is None or gate_busy == 0):
                direction = -1      # 예산 과다 — 감소

            prev_dir, cnt = streak.get(name, (0, 0))
            cnt = cnt + 1 if direction == prev_dir and direction != 0 else (1 if direction else 0)
            streak[name] = (direction, cnt)

            need = UP_HOLD if direction > 0 else DOWN_HOLD
            if direction == 0 or cnt < need:
                # 조절 유지 중에도 임대를 갱신함 (갱신이 없으면 기본 만료 후 계약값으로 복귀함)
                #   계약값 그대로(mult == 1.0)이면 전송하지 않음
                if not a.dry_run and abs(cur_mult[name] - 1.0) > 1e-9:
                    _post(f"{a.feeder_url}/feeder/ratios",
                          {"ratios": {name: round(base_ratio[name] * cur_mult[name], 4)},
                           "reason": "adaptive-renew"})
                continue

            new_mult = cur_mult[name] + STEP * direction
            clamped = min(BOUND_HI, max(BOUND_LO, new_mult))
            if clamped != new_mult:
                _warn_once(f"bound:{name}",
                           f"{name} 조절값이 상한을 벗어남({new_mult:.2f}) → "
                           f"{clamped:.2f} 로 되돌림. 배정 계약에서 멀어지지 않게 막는다.")
            if abs(clamped - cur_mult[name]) < 1e-9:
                continue

            new_ratio = round(base_ratio[name] * clamped, 4)
            log(f"{time.time():.2f}", name, f"usage={usage:.3f}", f"dt={elapsed:.2f}s",
                f"gate={gate_busy}",
                f"dir={direction:+d}", f"streak={cnt}",
                f"mult {cur_mult[name]:.2f}->{clamped:.2f}", f"ratio->{new_ratio}")
            if not a.dry_run:
                if _post(f"{a.feeder_url}/feeder/ratios",
                         {"ratios": {name: new_ratio},
                          "reason": f"adaptive-slice usage={usage:.2f} dir={direction:+d}"}):
                    n_apply += 1
            cur_mult[name] = clamped
            streak[name] = (direction, 0)      # 적용 후 연속 카운트 초기화(진동 방지)

        time.sleep(a.interval)


if __name__ == "__main__":
    main()
