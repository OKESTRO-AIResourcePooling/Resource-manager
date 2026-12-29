#!/usr/bin/env python3
"""폐루프 간섭 제어 데몬 (관측 → 판단 → 조절).

설계 원칙:
  - 평상시에는 제어하지 않음 (aggressor 해제 상태, 처리량 손실 없음)
  - victim p95 지연이 baseline × k_intervene 를 넘을 때만 aggressor 를 단계적으로 제한함
  - work-conserving: 간섭 감지 시에만 aggressor 크레딧을 제한하므로 victim 이 남는 자원을 사용함 (GPU 유휴 없음)
  - 히스테리시스: k_intervene(제한) > k_release(해제), 해제는 release_hold 초 동안 안정된 뒤에만 수행 (진동 방지)
  - 안전 기본값: victim 관측이 없거나 오래된 경우 보수적 단계로 낮춤 (WC 유지)

센서: SYNC/obs_<name>.json (워크로드 KRAKEN_OBS=1 리포터, 롤링 p95). 파일 기반
액추에이터: controller :8090 /feeder/{arm,release,ratios} (실행 중 변경, 10ms tick 반영)
  device-plugin 자동 배선(bless_feeder.go)은 LSU · 조합 변경 시에만 동작하므로 안정 상태에서는 충돌 없음

동작 on/off = 이 데몬의 기동/종료. 광고 · 플러그인은 변경하지 않음.
"""
import argparse, glob, json, os, signal, threading, time, urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer

# SIGTERM 수신 시에도 finally(원복: ratios_release + release)가 실행되도록 SystemExit 로 변환함
#   (파이썬 기본 SIGTERM 처리는 finally 없이 종료하므로, 표준 종료 신호에서 임대 만료(기본 3s)까지 기다리게 됨)
def _on_sigterm(_sig, _frame):
    raise SystemExit(143)


signal.signal(signal.SIGTERM, _on_sigterm)

# /healthz 상태 — 감시 대상 수 · 개입 횟수 · 현재 단계를 노출해 실제 동작 여부를 확인할 수 있게 함
_HEALTH = {"started_at": None, "watched": 0, "interventions": 0, "level": 0,
           "last_tick_age_s": None, "agg": None, "vic": None, "base_p95_ms": None,
           "lease_s": None, "handed_off": False}
_LAST_TICK = [0.0]


def _serve_health(port):
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.split("?")[0] != "/healthz":
                self.send_response(404); self.end_headers(); return
            st = dict(_HEALTH)
            st["last_tick_age_s"] = (round(time.time() - _LAST_TICK[0], 2)
                                     if _LAST_TICK[0] else None)
            b = json.dumps(st, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers(); self.wfile.write(b)

        def log_message(self, *a):
            pass
    try:
        HTTPServer(("0.0.0.0", port), H).serve_forever()
    except Exception as e:
        print(f"[loop][경고] /healthz 기동 실패 port={port} err={e!r} — "
              f"제어는 계속하되 상태 조회가 불가하다", flush=True)


_EV_WARNED = False


# 대칭 판정 임계
#   대칭(양쪽이 비슷하게 저하) 사례의 p95 비는 1.0 부근, 비대칭(한쪽만 저하) 사례는 2.2 부근으로 뚜렷이 갈림
#   두 군의 기하 중간점(약 1.49)을 반올림해 1.5 로 둠
#   의미: 양쪽이 비슷하게 저하되면 제한할 대상이 없음 (한쪽을 제한해도 손실 이전일 뿐 해소가 아님)
#   자원 종류(대역폭 / SM)를 몰라도 판정할 수 있다는 장점이 있음
SYMMETRY_RATIO = 1.5

# 대칭일 때의 절충안 — 완전히 생략하지 않음
#   대칭 상황에서는 1단계 제한이 오히려 손해일 수 있으므로, 한 칸만 내려 보고 개선이 없으면 즉시 3단계로 승격함
SYM_TRY_STEPS = 1          # 대칭 판정 시 내려볼 사다리 칸 수
SYM_IMPROVE = 0.05         # '개선' 기준: victim p95 가 5% 이상 낮아져야 한다.
#   근거: 회차 간 p95 편차(약 2%)의 약 3배를 개선 기준으로 두어 우연한 변동을 개선으로 오판하지 않음

_WARNED = set()
_WATCHED_VIC = [None]      # 현재 보호 대상 작업 (이름, 테넌트)


def _warn_once(key, msg):
    """경고 출력 — 같은 사유는 1회만."""
    if key not in _WARNED:
        _WARNED.add(key)
        print(f"[loop][경고] {msg}", flush=True)


def _get(url, timeout=2):
    """GET 헬퍼 (2단계 actuate_space → _sock_of 경로에서 사용)."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r)
    except Exception as e:
        print(f"[loop] GET 실패 {url}: {e}", flush=True)
        return None


def _post(url, body):
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=2) as r:
            return r.status < 300
    except Exception as e:
        print(f"[loop] POST 실패 {url}: {e}", flush=True)
        return False


_FEEDER_URL = ["http://localhost:8090"]      # main() 이 실제 값으로 채운다


def emit_event(reason, msg, warn=False):
    """K8s Event 발행. 실패해도 제어는 계속함.

    발행 경로는 컨트롤러 `/feeder/mode_event`(= mode_event.py)로 일원화함 (경로를 하나로 유지해 수정 지점을 단일화).
    컨트롤러를 사용할 수 없으면 kubectl 로 폴백하고 경고를 출력함.
    """
    ok = _post(_FEEDER_URL[0] + "/feeder/mode_event",
               {"reason_kind": reason, "tenant": "closed-loop", "mode": reason,
                "reason": msg[:180], "class": "", "warn": warn})
    if ok:
        return
    ev = {
        "apiVersion": "v1", "kind": "Event",
        "metadata": {"generateName": "kraken-loop-", "namespace": "default"},
        "involvedObject": {"kind": "Node", "name": "gpu-node-01"},
        "reason": reason, "message": msg,
        "type": "Warning" if warn else "Normal",
        "source": {"component": "kraken-closed-loop"},
    }
    import subprocess
    try:
        subprocess.run(["kubectl", "create", "-f", "-"], input=json.dumps(ev).encode(),
                       timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as e:
        # 이벤트 발행 실패는 제어를 막지 않지만, 기록이 남지 않으므로 1회 경고함
        global _EV_WARNED
        if not _EV_WARNED:
            _EV_WARNED = True
            print(f"[loop][경고] K8s 이벤트 발행 실패 err={e!r} → 제어는 계속하되 "
                  f"이벤트 기록이 남지 않는다.", flush=True)


def _declared_class(tenant, sock_dir="/var/lib/kraken/socks"):
    """역할 판정 소스 통일 — device-plugin 자동 배선이 읽는 선언 class 파일을 같은 위치에서 읽음.

    (역할 판정은 한 곳에서 하고, 자동 배선과 간섭 제어가 같은 값을 사용함)
    obs json 은 응답 시간 신호로만 사용함."""
    if not tenant:
        return None
    try:
        return open(os.path.join(sock_dir, tenant, "class")).read().strip() or None
    except OSError:
        return None


def read_obs(sync_dir, stale_s, base_p95=None, p95_fallback=False):
    """obs_*.json 을 읽어 victim / aggressor 로 분류. 최신 관측만 사용.

    1차 기준은 class 라벨 (memory=victim, compute=aggressor).

    class 만으로는 실제 저하 측을 잡지 못하는 경우가 있음:
      · 이종 라벨(memory + compute)이면 자동 배선의 relaxedDecision 이 memory 측 게이트를 해제하므로,
        실제 저하는 게이트에 묶인 compute 측에 나타남
      · 간섭이 큰 동종(대역폭) 쌍은 class 가 같아 aggressor 를 찾을 수 없음

      → 라벨로 쌍이 성립하지 않을 때만 실측 저하율로 판정함
        (base_p95 대비 p95 비가 큰 쪽 = victim, 작은 쪽 = aggressor)
        라벨로 쌍이 성립하면 기존 경로 그대로 동작함
    """
    now = time.time()
    vic, agg = None, None
    fresh = []
    aggs, vics = [], []
    for p in glob.glob(os.path.join(sync_dir, "obs_*.json")):
        try:
            with open(p) as f:
                o = json.load(f)
        except Exception:
            continue
        if now - o.get("ts", 0) > stale_s:
            continue
        fresh.append(o)
        # 역할은 선언 소스(자동 배선과 같은 class 파일)로 정함
        #   선언이 없으면 obs json 의 class 로 폴백 (선언 파일은 libbless 가 같은 env 로 기록하므로 정상 경로에서는 일치함)
        cls = _declared_class(o.get("tenant")) or o.get("class")
        if cls == "memory":
            vics.append(o)
        elif cls == "compute":
            agg = o
            aggs.append(o)
    # 배치 작업이 둘 이상이면 원인을 특정할 근거가 없으므로 개입하지 않음
    # 보호 대상이 둘 이상이면 기존 대상을 유지하고, 없으면 이름순 첫 번째를 선택함
    #   (디렉터리 순서에 따라 대상이 바뀌지 않게 함)
    if vics:
        vics.sort(key=lambda o: str(o.get("name") or o.get("tenant")))
        vic = next((o for o in vics if (o.get("name"), o.get("tenant")) == _WATCHED_VIC[0]), vics[0])
        if len(vics) > 1:
            _warn_once("multi_vic-%d" % len(vics),
                       f"지킬 작업이 {len(vics)}개 — 한 번에 하나만 지켜본다(지금 {vic.get('name')})")
    if len(aggs) > 1:
        _warn_once("multi_agg",
                   f"배치(compute) 측이 {len(aggs)}개 — 개입 규칙 미확립이라 "
                   f"개입하지 않는다(이벤트·로그만): "
                   f"{[x.get('tenant') or x.get('name') for x in aggs]}")
        _HEALTH["multi_agg"] = len(aggs)
        return vic, None
    _HEALTH["multi_agg"] = 0
    if vic is not None and agg is not None:
        return vic, agg
    # p95 순위 폴백은 옵션(기본 꺼짐) — 상주 모드에서는 사용하지 않음
    #   보호 대상은 선언(의도)으로 정함. prefill 은 스텝당 지연이 원래 길어 지연 순위로는 서빙 측으로 오인될 수 있음
    if not p95_fallback:
        return vic, agg
    # 라벨로 쌍이 성립하지 않으면 실측 저하율로 대체 판정 (경고 출력)
    cand = [o for o in fresh if o.get("p95_ms")]
    if len(cand) >= 2:
        cand.sort(key=lambda o: o["p95_ms"], reverse=True)
        _warn_once("obs_fallback",
                   f"class 라벨로 victim/aggressor 쌍이 서지 않는다 "
                   f"(labels={[o.get('class') for o in fresh]}) → 실측 p95 로 대체 판정: "
                   f"victim={cand[0].get('name')} p95={cand[0]['p95_ms']:.1f}ms / "
                   f"aggressor={cand[-1].get('name')} p95={cand[-1]['p95_ms']:.1f}ms")
        return cand[0], cand[-1]
    return vic, agg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sync-dir", required=True)
    ap.add_argument("--feeder-url", default="http://localhost:8090")
    ap.add_argument("--victim-p95-base", type=float, default=None,
                    help="victim solo p95(ms) 기준선 — 유지율·개입 임계 계산의 분모")
    ap.add_argument("--interval", type=float, default=0.5)
    # 기본값 1.7 — 약한 경합에서 과잉 개입을 막기 위한 값
    ap.add_argument("--k-intervene", type=float, default=1.7)   # baseline×이 값 초과 → 조임
    ap.add_argument("--k-release", type=float, default=1.2)     # baseline×이 값 미만 → 풂 후보
    ap.add_argument("--intervene-hold", type=float, default=2.0,
                    help="조이기 전 초과가 지속돼야 하는 시간(s) — 롤링 p95 순간 스파이크 무시")
    ap.add_argument("--release-hold", type=float, default=3.0)  # 풀기 전 안정 유지 시간(s)
    ap.add_argument("--min-dwell", type=float, default=1.0)     # 상태 전환 후 최소 체류(s)
    ap.add_argument("--steps", default="1.0,0.7,0.5,0.4")       # ratio 사다리(0=NONE/release)
    ap.add_argument("--stale", type=float, default=3.0)
    ap.add_argument("--ratio-lease-s", type=float, default=3.0,
                    help="몫 재설정 임대 수명(s). 갱신이 끊기면 "
                         "feeder 가 계약값으로 되돌린다. 기본값은 --stale 과 같다 — "
                         "'3초 넘게 소식이 없으면 믿지 않는다'를 양쪽이 같은 값으로 쓴다.")
    ap.add_argument("--safe-level", type=int, default=0,        # 보호 대상의 신호가 없을 때의 단계
                    help="0(기본) = 개입을 거두고 계약 그대로. 1 = 이전 동작(배치를 한 칸 줄여 둔다 — 재현용)")
    ap.add_argument("--log", default=os.environ.get("KRAKEN_LOOP_LOG", "/tmp/kraken_closed_loop.log"))
    ap.add_argument("--tag", default="")
    ap.add_argument("--emit-events", action="store_true")
    ap.add_argument("--p95-fallback", action="store_true",
                    help="라벨로 쌍이 안 설 때 p95 순위로 대체 판정 — "
                         "하네스 전용. 상주 모드 기본 꺼짐(지켜줄 쪽은 의도이지 "
                         "지연 순위가 아니다)")
    ap.add_argument("--observe-only", action="store_true",
                    help="관측 전용 — 판정·/healthz·retention 보고는 "
                         "하되 actuate(arm/release/ratios)를 하지 않는다")
    ap.add_argument("--report-retention", action="store_true",
                    help="victim 유지율(base/p95)을 컨트롤러 "
                         "/feeder/retention 으로 보고 — /metrics "
                         "kraken_slice_retention_ratio 배선")
    ap.add_argument("--health-port", type=int, default=0,
                    help=">0 이면 /healthz 를 그 포트에 연다")
    ap.add_argument("--duration", type=float, default=0, help=">0 이면 그 초 뒤 자동 종료")
    a = ap.parse_args()

    steps = [float(x) for x in a.steps.split(",")]
    _FEEDER_URL[0] = a.feeder_url          # emit_event 가 mode_event 경유로 쓴다
    # 기준선은 외부에서 받지 않고 개입 전(level 0) 관측으로 스스로 설정함
    #   - 외부 주입 기준선은 잘못된 단독 측정 · 하드코딩 값에 영향을 받을 수 있음
    #   - 자기 교정 방식은 단독 측정 회차가 필요 없고, 외부 워크로드에도 그대로 적용 가능함
    #   한계: 이미 경합이 시작된 뒤 붙으면 기준선이 저하된 값이 됨 → 기준 설정 시점과 값을 로그에 기록함 (BASE_LOCK)
    #   --victim-p95-base 를 지정하면 그 값을 사용함 (비교용)
    base = a.victim_p95_base
    self_base = {}          # tenant/name → 자기 기준 p95
    n_gpu = [None]          # feeder 에 등록된 GPU 테넌트 수(None = 모름)
    solo = {}               # 이름 → 단독 실행 시의 p95 표본(최근 10 s)
    base_locked = [False]
    lg = open(a.log, "a")
    lgf = [lg]
    last_line = [None, 0]

    def log(*x):
        # 상주 로그 — (ㄱ) 상한(16 MB)을 넘으면 .1 로 넘김 (ㄴ) 같은 상태("hold")가 이어지면
        #   10 s 에 한 번만 기록함
        line = "\t".join(str(i) for i in x)
        key = tuple(str(i) for i in x[3:]) if len(x) > 6 else None
        if key is not None and x[6] in ("hold", "FROZEN(handed-off)", "SYM_WAIT"):
            key = (x[3], x[6])
            if key == last_line[0] and time.time() - last_line[1] < 10.0:
                return
        last_line[0], last_line[1] = key, time.time()
        f = lgf[0]
        f.write(line + "\n"); f.flush()
        print("[loop] " + line, flush=True)
        try:
            if f.tell() > 16 * 1024 * 1024:
                f.close(); os.replace(a.log, a.log + ".1"); lgf[0] = open(a.log, "a")
        except OSError:
            pass

    if a.health_port:
        _HEALTH["started_at"] = round(time.time(), 3)
        _HEALTH["lease_s"] = a.ratio_lease_s
        threading.Thread(target=_serve_health, args=(a.health_port,),
                         daemon=True).start()
        print(f"[loop] /healthz :{a.health_port}", flush=True)
    log(f"# START tag={a.tag} base_p95={base}ms k_int={a.k_intervene} k_rel={a.k_release} "
        f"hold={a.release_hold} steps={steps} sync={a.sync_dir}")

    level = 0                 # 0 = NONE(release)
    last_change = 0.0
    below_since = None
    above_since = None        # p95 가 개입 임계 초과로 지속된 시각(스파이크 무시용)
    transitions = 0
    last_agg = None
    t_start = time.time()
    name_gen = {}            # obs name → tenant(devID) — 세대 감지
    nosig_check = [0.0]      # 신호 없는 파드 점검 주기 앵커
    retention_last = [0.0]   # 유지율 보고 주기 앵커

    # ── 단계 승격 ────────────────────────────────────────────
    # 단계 순서: 1단계 시간 재조정 → 2단계 SM 재조정 → 3단계 재배치 추천
    #   ① 공간 축은 실행 중 재설정이 불가함 (mps_env 는 프로세스 단위 환경 변수이므로 libbless 가 reconf_sm /
    #      set_limit_pct 를 거부함). 재설정 수단이 재스폰뿐이면 재배치(3단계)에 해당함
    #   ② 이기종 쌍의 이득은 메모리 측을 시간 게이트에서 해제하는 데서 나오며, 공간 상한 자체는 비용임
    #   → 1단계 시간 재조정으로 해소되지 않으면 3단계 재배치 추천으로 승격함
    #
    # 승격 기준:
    #   PROMOTE_AFTER_S — 1단계 사다리를 끝까지 내린 뒤에도 저하가 지속된 시간
    #     마지막 칸까지 min_dwell × (len(steps)-1) 이 걸리므로, 그 두 배가 지나도 해소되지 않으면 시간 축으로는 해소 불가로 판단함
    PROMOTE_AFTER_S = max(4.0, a.min_dwell * (len(steps) - 1) * 2)
    promoted_at = [0.0]      # 3단계 발행 시각(재발행 억제)
    # 재배치 추천 발행 후에는 시간 축 조정을 중단함
    #   - 3단계 이벤트(`TimeAxisExhausted`) 발행 후 계속 제한하면 victim 측이 오히려 저하될 수 있음
    #   - 그 시점의 사다리 위치를 유지함 (원복하면 aggressor 몫이 급변하므로 현 상태를 고정함)
    handed_off = [False]     # 상위(재배치)로 넘긴 뒤 = 시간 축 동결
    # 기준을 설정한 tick 에는 대칭을 판정하지 않음
    #   (자기 기준으로 나누므로 BASE_LOCK 시점 저하율은 항상 1.0 → 같은 tick 에 판정하면 항상 대칭이 됨)
    #   기준 확정 후 실제 저하가 나타날 시간을 둔 뒤 판정함
    SYM_DECIDE_AFTER_S = 3.0   # intervene_hold 기본값과 같음 — 개입 판정과 같은 시점에 확정
    base_lock_t = [None]
    REEMIT_S = 30.0          # 같은 추천을 반복 발행하지 않는 최소 간격

    def emit_relocation(agg_tenant, vic_tenant, usage_note):
        """3단계 — 재배치 추천. 파드를 직접 옮기지 않음 (외부 모니터링 · 스케줄링 계층이 이벤트를 소비함)."""
        now = time.time()
        if now - promoted_at[0] < REEMIT_S:
            return False
        promoted_at[0] = now
        payload = {
            "kind": "RelocationRecommendation",
            "reason": "TimeAxisExhausted",
            "detail": (f"시간 축 사다리를 끝까지 내렸으나 저하가 {PROMOTE_AFTER_S:.0f}s 이상 "
                       f"지속됨. 공간 축은 런타임 재설정 불가(mps_env)라 같은 노드에서 "
                       f"더 줄 수 있는 것이 없다."),
            "aggressor": agg_tenant, "victim": vic_tenant,
            "observation": usage_note,
            "recommend": {"action": "reschedule", "target": agg_tenant,
                          "to": "other-node-or-respawn-with-lower-space-share",
                          "note": "재스폰 시 BLESS_LIMIT_PCT 를 낮춰 스폰하면 공간 축이 반영된다"},
            "ts": now,
        }
        log(f"{now:.2f}", "PROMOTE-3", agg_tenant, json.dumps(payload, ensure_ascii=False)[:200])
        ok = _post(f"{a.feeder_url}/events/relocation", payload)
        if not ok:
            # 발행 실패 시 경고 출력
            print(f"[loop][경고] 재배치 추천 발행 실패 — 수신자가 이 신호를 받지 못한다. "
                  f"payload={json.dumps(payload, ensure_ascii=False)[:160]}", flush=True)
        return True

    # ── 2단계 — 공간(QMD TPC 마스크) 재조정 ──────────────────
    #   mps_env 는 프로세스 단위 env 라 실행 중 재설정이 불가하지만,
    #   QMD 는 커널 런치마다 마스크를 적용하므로 실행 중 변경이 가능함 (QMD 모드에서만 동작)
    #   순서는 1단계 시간 → 2단계 공간 — 시간 축이 비용이 작고 되돌리기 쉬움
    #
    # 승격 기준:
    #   SPACE_AFTER_S — 시간 사다리를 끝까지 내린 뒤에도 저하가 지속된 시간
    #     3단계(재배치)의 PROMOTE_AFTER_S 보다 먼저 와야 하므로 그 절반으로 둠 → 시간(1) → 공간(2) → 재배치(3) 순 승격
    #   SPACE_STEPS — 공간 사다리. 시간 사다리(steps)와 같은 모양으로 두어 두 축이 같은 속도로 움직이게 함 (pct 단위)
    SPACE_AFTER_S = PROMOTE_AFTER_S / 2.0
    SPACE_STEPS = [int(x * 100) for x in steps]      # 예: [100, 70, 50, 40] %
    space_level = [0]
    space_last = [0.0]
    # 대칭 판정 상태
    sym_tried = [False]        # 대칭 경로에서 사다리를 한 칸 내렸는지 여부
    sym_p95_at_try = [None]    # 그 시점 victim p95 (개선 판정 기준)
    sym_promoted = [False]
    # 대칭 판정은 개입 전에 한 번 확정하고 고정함
    #   (매 tick 재판정하면 사다리를 내리는 순간 한쪽만 제한되어 대칭성이 깨지고, 다음 tick 에 비대칭으로 판정됨)
    sym_locked = [None]        # None=미확정, True/False=확정
    SPACE_DWELL = max(2.0, a.min_dwell * 2)          # 공간 축은 시간 축보다 느리게 조정

    def _sock_of(tenant):
        """feeder status 에서 해당 테넌트의 libbless 소켓 경로 조회."""
        st = _get(f"{a.feeder_url}/feeder/status")
        if not st:
            return None
        return (st.get("tenants", {}).get(tenant) or {}).get("sock")

    def actuate_space(lvl, agg_tenant, reason):
        """2단계 — aggressor 의 TPC 몫을 줄임. QMD 모드에서만 유효함."""
        # 관측 전용이면 공간 몫도 보내지 않음(actuate 와 같은 규칙)
        if a.observe_only:
            log(f"{time.time():.2f}", "OBSERVE-ONLY", agg_tenant,
                f"space_lvl={lvl}", reason, "(actuate_space 생략)")
            return False
        sock = _sock_of(agg_tenant)
        if not sock:
            print(f"[loop][경고] 2단계: {agg_tenant} 소켓을 찾지 못해 공간 재조정을 "
                  f"건너뛴다(시간 축만 적용된 상태로 남는다)", flush=True)
            return False
        pct = SPACE_STEPS[min(lvl, len(SPACE_STEPS) - 1)]
        try:
            import socket as _s
            c = _s.socket(_s.AF_UNIX, _s.SOCK_DGRAM)
            c.settimeout(1.0)
            c.sendto(f"qmd_pct {pct}".encode(), sock)
            c.close()
        except Exception as e:
            # 실패 시 경고 출력
            print(f"[loop][경고] 2단계 전송 실패 tenant={agg_tenant} sock={sock} "
                  f"err={e!r} → 공간 몫이 바뀌지 않았다", flush=True)
            return False
        log(f"{time.time():.2f}", "SPACE", agg_tenant, f"lvl={lvl}", f"pct={pct}", reason)
        return True

    we_armed = set()            # 이 루프가 건 게이트(와이어러가 건 것과 구분)

    def contract_of(tenant):
        """(계약 몫, 현재 게이트 무장 여부). 사다리는 계약 대비 비율로 적용함
        (절대값으로 적용하면 계약이 작은 작업의 몫이 오히려 커질 수 있음)."""
        st = _get(f"{a.feeder_url}/feeder/status")
        t = ((st or {}).get("tenants") or {}).get(tenant)
        if not t:
            return None, None
        return t.get("contract", t.get("ratio")), bool(t.get("armed"))

    def actuate(lvl, agg_tenant, reason):
        # 관측 전용 모드 — 실행하지 않은 조치를 로그로 남김
        if a.observe_only:
            log(f"{time.time():.2f}", "OBSERVE-ONLY", agg_tenant,
                f"lvl={lvl}", reason, "(actuate 생략)")
            return
        # 0 단계 = 개입하지 않음 — 와이어러가 정한 상태를 유지함.
        #   모든 GPU 파드는 계약 몫으로 게이트에 걸려 있는 것이 기본 상태이므로 여기서 게이트를 해제하지 않음
        #   (해제하면 배치 작업이 계약보다 많이 사용하고, 이 프로세스가 종료되어도 해제 상태가 남음)
        if lvl == 0:
            # 임대를 해제하면 feeder 가 계약값으로 되돌림
            _post(f"{a.feeder_url}/feeder/ratios_release", {"tenants": [agg_tenant]})
            if agg_tenant in we_armed:            # 이 루프가 건 게이트만 해제함
                we_armed.discard(agg_tenant)
                _post(f"{a.feeder_url}/feeder/release", {"tenant": agg_tenant})
        else:
            c, armed = contract_of(agg_tenant)
            if c is None:
                _warn_once("contract-" + str(agg_tenant),
                           f"{agg_tenant} 의 계약 몫을 읽지 못했다 → 개입을 보내지 않는다(근거 없는 값을 보내지 않는다)")
                return
            if not armed:
                we_armed.add(agg_tenant)
                _post(f"{a.feeder_url}/feeder/arm", {"tenant": agg_tenant})
            _post(f"{a.feeder_url}/feeder/ratios",
                  {"ratios": {agg_tenant: round(c * steps[lvl], 6)}, "reason": reason,
                   "lease_s": a.ratio_lease_s})

    def renew_lease(lvl, agg_tenant):
        """임대 갱신 — 개입 중에는 매 tick 만료를 연장함.

        갱신이 없으면 임대 만료로 개입이 해제되고, 프로세스가 중단되면 feeder 가 계약값으로 복귀함 (의도된 동작)."""
        if lvl <= 0:
            return
        # 관측 전용에서는 임대 갱신도 보내지 않음 — 보내면 무장된 aggressor 의 몫이
        #   사다리 값으로 바뀜
        if a.observe_only:
            return
        c, _ = contract_of(agg_tenant)
        if c is None:
            return                  # 조회 실패 시 갱신하지 않음 — 만료되면 feeder 가 계약값으로 되돌림
        _post(f"{a.feeder_url}/feeder/ratios",
              {"ratios": {agg_tenant: round(c * steps[lvl], 6)}, "reason": "lease-renew",
               "lease_s": a.ratio_lease_s})

    try:
        while True:
            time.sleep(a.interval)
            if a.duration and time.time() - t_start > a.duration:
                break
            now = time.time()
            vic, agg = read_obs(a.sync_dir, a.stale, p95_fallback=a.p95_fallback)

            # ── 파드 세대 인식 ──────────────────────────────
            #   감지 기준 = obs name → tenant(devID) 매핑 변화
            #   파드가 교체되면 obs 파일명은 같아도 devID 가 바뀜. 교체 감지 시 이전 세대의 상태를 모두 폐기함
            #   (기준선 · 대칭 판정 · 사다리 위치 · 핸드오프). 임대는 만료로 자동 해제됨
            gen_reset = False
            for o in (vic, agg):
                if not o:
                    continue
                nm, tn = o.get("name"), o.get("tenant")
                if not nm or not tn:
                    continue
                # 세대 = (devID, pid) — 파드 교체 후 같은 devID 가 재할당될 수 있으므로 pid 도 함께 사용함
                #   (pid 는 새 컨테이너에서 반드시 바뀜, 워크로드가 obs 에 기록)
                gen = (tn, o.get("pid"))
                old_gen = name_gen.get(nm)
                if old_gen is not None and old_gen != gen:
                    gen_reset = True
                    log(f"{now:.2f}", "GEN_RESET", nm, f"{old_gen}->{gen}",
                        "기준선·사다리·대칭 판정 폐기(새 세대)")
                name_gen[nm] = gen
            if gen_reset:
                self_base.clear(); solo.clear()
                base = a.victim_p95_base          # 외부 주입값 외에는 다시 측정함
                base_locked[0] = False; base_lock_t[0] = None
                sym_locked[0] = None; sym_tried[0] = False; sym_p95_at_try[0] = None
                sym_promoted[0] = False; handed_off[0] = False
                level = 0; above_since = None; below_since = None
                last_agg = None                   # 이전 devID 로 요청이 나가지 않게 초기화
                _HEALTH["gen_resets"] = _HEALTH.get("gen_resets", 0) + 1

            # 신호 없는 파드 노출 — feeder 테넌트 중 obs 가 없는 수 (개입 대상 아님, 수치로 노출)
            if now - nosig_check[0] >= 5.0:
                nosig_check[0] = now
                try:
                    st = json.load(urllib.request.urlopen(
                        a.feeder_url + "/feeder/status", timeout=2))
                    # NPU 요청 게이트의 테넌트는 GPU 간섭과 무관하므로 GPU 테넌트만 집계함
                    tens = {n for n, t in st.get("tenants", {}).items()
                            if t.get("resource", "gpu") == "gpu"}
                    n_gpu[0] = len(tens)
                    # 신호 유무는 obs 파일의 존재(최신 여부)로 판단하며 역할 분류와는 무관함
                    seen = set()
                    for _p in glob.glob(os.path.join(a.sync_dir, "obs_*.json")):
                        try:
                            _o = json.load(open(_p))
                            if now - _o.get("ts", 0) <= a.stale and _o.get("tenant"):
                                seen.add(_o["tenant"])
                        except Exception:
                            pass
                    nosig = sorted(tens - seen)
                    _HEALTH["watched"] = len(tens)
                    _HEALTH["no_signal_pods"] = len(nosig)
                    if nosig:
                        _warn_once("nosig-" + ",".join(nosig),
                                   f"응답 시간 신호 없는 파드 {len(nosig)}개 — 개입 대상 아님: {nosig}")
                except Exception:
                    pass

            # ── 보호 대상 변경 ─────────────────────────────────
            #   이전 작업의 기준선을 새 작업에 적용하면 저하율을 잘못 판단하므로 기준선을 다시 측정함
            #   (세대 감지(GEN_RESET)는 같은 이름의 교체만 처리함)
            if vic:
                vid = (vic.get("name"), vic.get("tenant"))
                if vid != _WATCHED_VIC[0]:
                    if _WATCHED_VIC[0] is not None:
                        if level > 0 and last_agg:
                            actuate(0, last_agg, "victim-changed")
                        level = 0; above_since = None; below_since = None; last_change = now
                        base = a.victim_p95_base
                        base_locked[0] = False; base_lock_t[0] = None
                        sym_locked[0] = None; sym_tried[0] = False; sym_p95_at_try[0] = None
                        sym_promoted[0] = False; handed_off[0] = False
                        log(f"{now:.2f}", "VICTIM_CHANGED", _WATCHED_VIC[0][0], "→", vid[0], "기준선 새로 잡음", "-", "-")
                    _WATCHED_VIC[0] = vid

            # ── 보호 대상의 단독 기준선 ───────────────────────────
            #   두 작업이 함께 실행된 뒤의 값을 기준으로 삼으면 이미 저하된 값이 기준이 되므로,
            #   GPU 에 해당 작업만 있는 동안(feeder 등록 1개)의 p95 를 모아 기준으로 사용함.
            #   단독 구간이 없으면 함께 관측된 시점의 값을 사용하고 로그에 출처를 남김.
            #   작업 수는 보호 대상이 있는 동안 매 주기 새로 조회함
            gpu_ten = {}
            if vic:
                st = _get(f"{a.feeder_url}/feeder/status")
                gpu_ten = {n: t for n, t in ((st or {}).get("tenants") or {}).items()
                           if t.get("resource", "gpu") == "gpu"}
                n_gpu[0] = len(gpu_ten) if st else None
            if vic and vic.get("p95_ms") and agg is None and level == 0 and n_gpu[0] == 1:
                k = vic.get("name") or vic.get("tenant") or "vic"
                solo.setdefault(k, deque(maxlen=20)).append(vic["p95_ms"])     # 0.5 s 주기 × 20 = 최근 10 s

            # ── 배치 쪽이 응답 시간을 보고하지 않는 경우 ─────────────────
            #   보호 대상 외에 게이트가 걸린 GPU 작업이 하나뿐이면 그 작업을 조정 대상으로 함
            #   (둘 이상이면 원인을 특정할 수 없으므로 개입하지 않음)
            agg_inferred = False
            if vic and agg is None and _HEALTH.get("multi_agg", 0) == 0 and (n_gpu[0] or 0) >= 2:
                cand = [n for n, t in gpu_ten.items()
                        if n != vic.get("tenant") and (t.get("armed") or n in we_armed)]
                if len(cand) == 1:
                    agg, agg_inferred = {"tenant": cand[0], "name": cand[0], "p95_ms": None}, True

            newly = False
            if agg:
                t = agg.get("tenant")
                newly = (t != last_agg)
                if newly and last_agg is not None:
                    # 배치 작업이 바뀜 — 이전 작업에 대한 개입을 이어받지 않음
                    if level > 0:
                        actuate(0, last_agg, "aggressor-changed")
                    level = 0; above_since = None; below_since = None; last_change = now
                    base_locked[0] = False; base_lock_t[0] = None
                    sym_locked[0] = None; sym_tried[0] = False; sym_p95_at_try[0] = None
                    sym_promoted[0] = False; handed_off[0] = False
                last_agg = t
            if not last_agg:
                continue  # aggressor 미등장 — 대상 없음
            # 처음 관측된 배치 작업에는 아무 명령도 보내지 않음
            if newly and level == 0:
                log(f"{now:.2f}", "-", "-", 0, steps[0], transitions, "WATCH", last_agg)

            # 보호 대상의 신호가 없으면 개입을 해제함(기본 --safe-level 0 = 계약 그대로).
            #   축소 근거가 없는 상태에서 배치 작업의 몫을 줄이지 않음
            if not vic or vic.get("p95_ms") is None:
                if level != a.safe_level and (now - last_change) >= a.min_dwell:
                    old = level; level = a.safe_level; last_change = now; transitions += 1
                    above_since = None; below_since = None
                    actuate(level, last_agg, f"no-victim-signal {old}->{level}")
                    log(f"{now:.2f}", "NA", "NA", level, steps[level], transitions, "NO_VICTIM_SIGNAL")
                elif level > 0:
                    renew_lease(level, last_agg)
                continue

            p95 = vic["p95_ms"]
            # 기준선 확정(BASE_LOCK)은 r 계산보다 먼저 수행해야 함 (base 가 None 으로 시작하므로)
            ap95_pre = (agg or {}).get("p95_ms")
            if not base_locked[0] and level == 0 and p95 and (ap95_pre or agg_inferred):
                vk0 = (vic.get("name") or vic.get("tenant") or "vic")
                ak0 = ((agg or {}).get("name") or (agg or {}).get("tenant") or "agg")
                sv = sorted(solo.get(vk0) or [])
                own = sv[len(sv) // 2] if len(sv) >= 5 else None     # 표본 5개(2.5 s) 미만이면 사용하지 않음
                self_base[vk0] = own or p95; self_base[ak0] = ap95_pre
                base_locked[0] = True; base_lock_t[0] = now
                if own and a.victim_p95_base is None:
                    base = own            # 가장 최근의 단독 구간을 우선함(요청 특성이 바뀌었을 수 있음)
                elif base is None:
                    base = p95
                _HEALTH["base_source"] = "단독 구간" if own else "같이 돌기 시작한 순간(이미 느려진 값일 수 있음)"
                log(f"{now:.2f}", "BASE_LOCK", f"{vk0}={(own or p95):.1f}ms",
                    f"{ak0}={ap95_pre:.1f}ms" if ap95_pre else f"{ak0}=신호 없음", f"r_base={base:.1f}",
                    f"출처={_HEALTH['base_source']}", f"단독표본={len(sv)}", "-")
            elif base_locked[0] and level == 0 and ap95_pre:
                # 배치 작업은 등록된 뒤에 첫 응답 시간을 보고하므로, 배치 쪽 기준선은 첫 신호가 온 시점에 설정함.
                #   기준선이 없으면 대칭 판정이 저하율이 아닌 지연의 절대값을 비교하게 되어 항상 비대칭으로 판정됨
                ak0 = (agg.get("name") or agg.get("tenant") or "agg")
                if not self_base.get(ak0):
                    self_base[ak0] = ap95_pre
                    log(f"{now:.2f}", "BASE_LOCK", f"{ak0}={ap95_pre:.1f}ms", "배치 쪽 첫 신호", "-", "-", "-", "-")
            if base is None:
                # 두 관측이 모두 모이지 않음 — 판정 보류 (경고 출력)
                _warn_once("base_wait", "기준선 미확정(관측 2개 대기 중) → 판정 보류")
                time.sleep(a.interval); continue
            r = p95 / base
            act = "hold"

            # 유지율 보고 — victim 의 base/p95 를 컨트롤러로 전송함 (신호가 있는 테넌트만)
            if a.report_retention and now - retention_last[0] >= 1.0:
                retention_last[0] = now
                _post(f"{a.feeder_url}/feeder/retention",
                      {"tenant": vic.get("tenant"), "name": vic.get("name"),
                       "retention": round(min(base / p95, 1.0), 4) if p95 else None,
                       "p95_ms": p95, "base_ms": base, "ts": now})

            # ── 대칭 판정 ────────────────────────────────────
            #   양쪽이 비슷하게 저하되면 제한할 대상이 없으므로 사다리를 끝까지 내리면 상황만 악화됨
            #   완전히 생략하지 않고 한 칸만 시도한 뒤 즉시 승격함. 비대칭이면 이 블록을 건너뜀
            ap95 = ap95_pre
            # sym 은 절대 p95 비가 아니라 각자의 저하율 비로 계산함
            #   (역할이 다르면 기준 지연 차이가 커서 절대 비로는 항상 비대칭으로 판정됨)
            sym = None; sym_abs = None
            if ap95 and p95:
                sym_abs = max(p95, ap95) / min(p95, ap95)     # 절대 비 (비교용 기록)
                vk = (vic.get("name") or vic.get("tenant") or "vic")
                ak = ((agg or {}).get("name") or (agg or {}).get("tenant") or "agg")
                bv, ba = self_base.get(vk), self_base.get(ak)
                if bv and ba:
                    dv, da = p95 / bv, ap95 / ba              # 각자의 저하율
                    if dv > 0 and da > 0:
                        sym = max(dv, da) / min(dv, da)
                if sym is None:
                    sym = sym_abs                              # 기준 미확정 구간 폴백
            # 임계 초과의 지속 시간(순간적인 증가는 무시) — 아래 대칭 판정과 개입에 함께 사용함
            if r > a.k_intervene:
                if above_since is None:
                    above_since = now
            else:
                above_since = None
            sustained = above_since is not None and (now - above_since) >= a.intervene_hold
            # 판정 시점 = 임계 초과가 intervene_hold 만큼 지속된 때.
            #   두 작업의 신호는 도착 시점이 다르므로(0.5 s 주기) 초과 직후에 판정하면 한쪽만 저하된 것으로 잘못 볼 수
            #   있고, 저하가 시작되기 전에 판정하면 항상 대칭으로 확정됨
            if (sym_locked[0] is None and level == 0 and sustained and agg_inferred
                    and base_lock_t[0] is not None):
                sym_locked[0] = False          # 배치 쪽 응답 시간 신호가 없음 — 비교할 값이 없으므로 기존 사다리 적용
            if (sym_locked[0] is None and level == 0 and sym is not None and sustained
                    and base_lock_t[0] is not None
                    and (now - base_lock_t[0]) >= SYM_DECIDE_AFTER_S):
                sym_locked[0] = (sym <= SYMMETRY_RATIO)
                _warn_once("sym_lock",
                           f"대칭 판정 확정: sym={sym:.3f} (구 지표 절대비={sym_abs:.3f}) → "
                           f"{'대칭(한 칸 시도 후 즉시 승격)' if sym_locked[0] else '비대칭(기존 사다리)'}")
            symmetric = bool(sym_locked[0])

            if symmetric and r > a.k_intervene and not sym_promoted[0]:
                if not sym_tried[0]:
                    if (now - last_change) >= a.min_dwell and level < len(steps) - 1:
                        old_lv = level
                        level = min(level + SYM_TRY_STEPS, len(steps) - 1)
                        last_change = now; transitions += 1
                        sym_tried[0] = True; sym_p95_at_try[0] = p95
                        actuate(level, last_agg, f"sym-try r={r:.2f} sym={sym:.3f}")
                        log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level],
                            transitions, f"SYM_TRY({old_lv}->{level})")
                    continue
                # 한 칸 내린 뒤 개선이 없으면 즉시 3단계
                if (now - last_change) >= a.min_dwell:
                    prev = sym_p95_at_try[0] or p95
                    improved = (prev - p95) / prev >= SYM_IMPROVE
                    if improved:
                        log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level],
                            transitions, f"SYM_IMPROVED({(prev-p95)/prev*100:.1f}%)")
                        sym_tried[0] = False; sym_p95_at_try[0] = None
                    else:
                        sym_promoted[0] = True
                        # sym 이 None 인 tick(한쪽 관측 결손)에서도 포맷 오류가 나지 않도록 처리함
                        emit_relocation(last_agg, vic.get("tenant") if vic else None,
                                        f"symmetric-degradation sym={sym if sym is None else round(sym,3)} "
                                        f"one-step-no-improve({(prev-p95)/prev*100:+.1f}%)")
                        handed_off[0] = True      # 시간 축 동결
                        log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level],
                            transitions, "SYM_PROMOTE-3")
                    continue
                continue
            # 비대칭으로 확정되면 아래 기존 절차를 그대로 적용함
            if sym_locked[0] is None and r > a.k_intervene:
                # 대칭 판정이 확정되기 전에는 사다리를 내리지 않음 — 개입 자체가
                # 대칭 여부를 바꾸기 때문임
                log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level],
                    transitions, "SYM_WAIT",
                    (f"sym={sym:.3f}/abs={sym_abs:.3f}" if sym and sym_abs else "sym=NA"))
                time.sleep(a.interval); continue

            # 상위로 넘긴 뒤에는 시간 축을 변경하지 않음 (현 위치 고정)
            if handed_off[0]:
                # 보호 대상이 회복되면 동결도 해제함 — 회복 후에도 배치 작업이 축소된 상태로 남지 않게 함
                if r < a.k_release:
                    if below_since is None:
                        below_since = now
                    elif (now - below_since) >= a.release_hold:
                        old = level; level = 0; last_change = now; transitions += 1
                        below_since = None; above_since = None
                        handed_off[0] = False; sym_locked[0] = None; sym_tried[0] = False
                        sym_p95_at_try[0] = None; sym_promoted[0] = False
                        actuate(0, last_agg, f"unfreeze r={r:.2f} {old}->0")
                        log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level], transitions, "UNFREEZE")
                        continue
                else:
                    below_since = None
                # 동결 중에도 임대를 계속 갱신함. 갱신이 없으면 임대 만료(기본 3초) 후
                #   feeder 가 계약값으로 되돌려 동결이 해제됨. 이 프로세스가 종료되면
                #   임대가 만료되어 계약값으로 복귀함
                renew_lease(level, last_agg)
                log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level],
                    transitions, "FROZEN(handed-off)",
                    (f"sym={sym:.3f}/abs={sym_abs:.3f}" if sym and sym_abs else "sym=NA"))
                time.sleep(a.interval); continue

            # 개입: 임계 초과가 intervene_hold 초 이상 지속될 때만 축소함(순간적인 증가는 무시)
            #   (above_since · sustained 는 위 대칭 판정에서 계산함)
            # 3단계 — 사다리 끝(level=max)에서도 저하가 지속되면 시간 축으로는 해소할 수 없음.
            #   공간 축은 실행 중 재설정할 수 없으므로 재배치를 권고함
            # 2단계 — 시간 사다리 끝에서 SPACE_AFTER_S 지속 시 공간 몫을 줄임.
            #   시간 축이 최저 단계(steps[-1])로 고정된 상태에서만 공간을 조정해 과도한 축소를 막음
            if (sustained and level >= len(steps) - 1
                    and above_since is not None
                    and (now - above_since) >= SPACE_AFTER_S
                    and space_level[0] < len(SPACE_STEPS) - 1
                    and (now - space_last[0]) >= SPACE_DWELL):
                space_level[0] += 1
                space_last[0] = now
                if actuate_space(space_level[0], last_agg,
                                 f"space-tighten r={r:.2f} lvl={space_level[0]}"):
                    if a.emit_events:
                        emit_event("SpaceControlApplied",
                                   f"aggressor TPC → {SPACE_STEPS[space_level[0]]}% "
                                   f"(time axis exhausted, r={r:.2f})")
            # 저하가 해소되면 공간도 복원함 (진동 방지: 시간 축이 완전히 해제된 뒤에만)
            if level == 0 and space_level[0] > 0 and (now - space_last[0]) >= SPACE_DWELL:
                space_level[0] = 0
                space_last[0] = now
                actuate_space(0, last_agg, "space-release(level=0)")

            if (sustained and level >= len(steps) - 1
                    and above_since is not None
                    and (now - above_since) >= PROMOTE_AFTER_S):
                emit_relocation(last_agg, vic.get("tenant") if vic else None,
                                f"victim p95 {p95:.1f}ms = {r:.2f}x baseline, "
                                f"level={level}(max) ratio={steps[level]}")
                handed_off[0] = True      # 시간 축 동결
            if sustained and level < len(steps) - 1 and (now - last_change) >= a.min_dwell:
                old = level; level += 1; last_change = now; below_since = None
                above_since = now; transitions += 1        # 다음 단계도 재확인 필요
                actuate(level, last_agg, f"intervene r={r:.2f} {old}->{level}")
                act = "TIGHTEN"
                if a.emit_events and old == 0:
                    emit_event("InterferenceDetected",
                               f"victim p95 {p95:.1f}ms = {r:.2f}x baseline — tighten aggressor to {steps[level]}", warn=True)
                if a.emit_events:
                    emit_event("ControlModeSwitched", f"level {old}->{level} ratio={steps[level]}")
            elif r < a.k_release:
                if below_since is None:
                    below_since = now
                elif (now - below_since) >= a.release_hold and level > 0 and (now - last_change) >= a.min_dwell:
                    old = level; level -= 1; last_change = now; below_since = now; transitions += 1
                    actuate(level, last_agg, f"release r={r:.2f} {old}->{level}")
                    act = "LOOSEN"
                    if level == 0:            # 개입 1회 종료 — 다음 개입에서 대칭 여부를 새로 판정함
                        sym_locked[0] = None; sym_tried[0] = False
                        sym_p95_at_try[0] = None; sym_promoted[0] = False
                    if a.emit_events:
                        emit_event("ControlModeSwitched", f"level {old}->{level} ratio={steps[level]}")
            else:
                below_since = None  # 중간 구간 = 유지 (진동 방지 데드밴드)

            renew_lease(level, last_agg)   # 개입 중 임대 갱신
            _LAST_TICK[0] = now
            _HEALTH.update(watched=len(glob.glob(os.path.join(a.sync_dir, "obs_*.json"))),
                           interventions=transitions, level=level,
                           agg=last_agg, vic=(vic or {}).get("name"),
                           base_p95_ms=round(base, 1) if base else None,
                           handed_off=handed_off[0])
            log(f"{now:.2f}", f"{p95:.1f}", f"{r:.2f}", level, steps[level], transitions, act,
                (f"sym={sym:.3f}/abs={sym_abs:.3f}" if sym and sym_abs else "sym=NA"))
    finally:
        # 종료 시 aggressor 를 원래 상태로 되돌림
        # 관측 전용은 변경한 것이 없으므로 되돌리지 않음(release 를 보내면 와이어러가 건 게이트가 해제됨).
        #   개입 모드에서도 와이어러가 건 게이트는 해제하지 않고 임대만 해제해 계약값으로 되돌림
        if last_agg and not a.observe_only:
            _post(f"{a.feeder_url}/feeder/ratios_release", {"tenants": [last_agg]})
            if last_agg in we_armed:
                _post(f"{a.feeder_url}/feeder/release", {"tenant": last_agg})
        log(f"# END transitions={transitions}")
        lgf[0].close()


if __name__ == "__main__":
    main()
