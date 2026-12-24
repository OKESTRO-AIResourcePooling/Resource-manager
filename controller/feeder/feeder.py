"""time_credit 상주 피더 — controller ↔ libbless 시간 크레딧 채널.

프로토콜 (libbless time_mode / time_credit / time_add / time_stats):
  arm    : "time_mode 1" + "time_credit 0"  (즉시 게이트 무장)
  tick   : TICK_S(10ms)마다 각 테넌트에 "time_add <TICK×1e6×scale×ratio_i/Σ>"
  release: "time_credit -1"  (무제한 플래그 — 게이트 해제)
  샘플   : "time_stats" → 테넌트 로그의 total=(청구 μs) 파싱 → 점유 산출

envelope 스케일: 기본 Σ=1.0 (in-envelope — 격리 조건). 완화값(예: 1.6)은 옵션으로만 사용.
"""
import json
import os
import re
import socket
import threading
import time

TICK_S = 0.010            # 충전 주기 tick (10ms)

# 몫 재설정의 기본 임대 수명(s) — set_ratios 에 lease_s 가 없어도 만료가 적용됨 (무기한 고정 방지)
#   근거: 갱신 주체의 주기
#     - closed_loop     : --interval 0.5s, 개입 중 매 루프 renew_lease
#     - 적응형 slice_loop: --interval 1.0s, 조절 중 매 루프 재전송
#   최장 갱신 주기 1.0s × 3 = 3.0s — 일시 지연(관측 파일 stale · HTTP 재시도)을 2회까지 허용하면서,
#   갱신 주체가 중단된 뒤 3초 안에 계약값으로 복귀함
#   lease_s <= 0 → 무기한 (호출자 책임, 이력에 기록)
RATIO_LEASE_DEFAULT_S = float(os.environ.get("KRAKEN_RATIO_LEASE_S", "3.0"))

# ── 몫 재설정 임대(lease) ──────────────────────────────────────
# 목적: 재설정된 몫이 제어기 비정상 종료(SIGKILL 등) 후에도 남는 문제를 방지함
#   - 재설정에 만료 시각을 붙이고, 갱신이 끊기면 feeder 가 스스로 계약값으로 복귀함
#   - 제어기의 정리 코드 실행 여부에 의존하지 않는 구조적 복귀
# RATIO_LEASE_S 는 closed_loop 이 관측을 stale 로 판단하는 기준(--stale 기본 3.0s)과 같은 값을 사용함
RATIO_LEASE_S = float(os.environ.get("KRAKEN_RATIO_LEASE_S", "3.0"))
DEFAULT_ENV_SCALE = 1.0   # in-envelope Σ=TICK. 완화값(1.6 등)은 옵션

# 자원 종류별 봉투 — GPU 와 NPU 는 서로 다른 장치이므로 Σratio 를 따로 계산함.
#   한 봉투로 합치면 NPU 테넌트가 추가되는 순간 GPU 테넌트의 몫이 max(1,Σ) 정규화로 줄어듦
#   "gpu" 가 아닌 자원은 resource 문자열이 같은 테넌트끼리 Σ 를 계산함(예: "npu:qwen")
#   NPU 봉투 크기: 요청 게이트는 처리기(worker) 여러 개가 동시에 요청을 실행하므로 1틱에 사용할 수 있는
#   실행 시간이 실제 경과 시간보다 큼. 기본 3.0(처리기 4개 기준, 100 ms 당 300,000 μs)
def _npu_pool_scale():
    raw = os.environ.get("KRAKEN_NPU_POOL_SCALE", "3.0")
    try:
        v = float(raw)
        if v > 0:
            return v
    except ValueError:
        pass
    print(f"[feeder][경고] KRAKEN_NPU_POOL_SCALE={raw!r} 를 해석할 수 없다(양수) → 3.0 사용", flush=True)
    return 3.0


NPU_POOL_SCALE = _npu_pool_scale()

# 봉투 정책: strict = Σ(등록 ratio) ≤ 1.0 강제
# relaxed_hetero/capped_hetero = 이종 조합 완화 규약에서만 Σ>1 등록 허용
# (보호 대상은 게이트를 걸지 않는 것이 정상 경로이며, budgets() 의 봉투 불변식은
# 무장된 테넌트에만 적용됨)
ENV_POLICIES = ("strict", "relaxed_hetero", "capped_hetero")

# ── 유휴 몫 재분배 ─────────────────────────────────────────────────
#   기본 꺼짐 (선택 기능). KRAKEN_REDIST=1 로 켬. 꺼진 상태의 동작은 기존과 같음
REDIST_ON = os.environ.get("KRAKEN_REDIST", "0") == "1"
#   추가 사용 의사 판정 — 한 평가창에서 부여량 대비 미사용량이 tick 하나 분 이하이면 추가 사용 의사가 있는 것으로 봄
#     허용 여유 = 부여량 ÷ REDIST_EVAL_TICKS (창이 25 tick 이면 4%) — tick · 창 길이를 바꿔도 의미가 유지됨
REDIST_HUNGRY_FRAC = float(os.environ.get("KRAKEN_REDIST_HUNGRY_FRAC", "1.0"))
#   진동 방지 — 연속 N 회 같은 판정이어야 상태를 바꾸고(HOLD), 바꾼 뒤 M 회는 유지(DWELL)
#     closed_loop 의 intervene-hold / min-dwell 과 같은 구조. 재분배는 tick 단위 조정이므로 더 짧게 설정함
REDIST_HOLD = int(os.environ.get("KRAKEN_REDIST_HOLD", "5"))
REDIST_DWELL = int(os.environ.get("KRAKEN_REDIST_DWELL", "10"))
#   판정 주기 — tick(10ms)마다 판정하면 로그가 과도하게 늘고 크레딧 갱신 전에 다시 읽게 되므로 tick 배수로 둠
#     25 tick = 250ms → 허용 여유 4%, HOLD 5 회 기준 1.25s 만에 전환
REDIST_EVAL_TICKS = int(os.environ.get("KRAKEN_REDIST_EVAL_TICKS", "25"))

# 추가 사용 의사의 판정 방식
#   credit(기본) = 실제 크레딧 잔량. 무장 시 libbless 크레딧을 0 으로 맞추므로(time_credit 0)
#                  이후 잔량 = 보낸 충전량 − 청구 증가분. 잔량이 한 틱 분 이하이면 추가 사용 의사가 있는 것으로,
#                  결정 지평만큼 쌓이면 여유가 있는 것으로 판정함(그 사이에서는 유지)
#   slack        = 첫 관측을 기준점으로 한 상대 잔량 + HOLD/DWELL(비교용)
#                  기준점에 따라 잔량이 어긋날 수 있고, 청구가 한 평가주기 늦게 반영되어 진동할 수 있음
def _redist_signal():
    v = os.environ.get("KRAKEN_REDIST_SIGNAL", "credit")
    if v not in ("credit", "slack"):
        print(f"[feeder][경고] KRAKEN_REDIST_SIGNAL={v!r} 는 모르는 값이다(credit|slack) → credit 사용", flush=True)
        return "credit"
    return v


REDIST_SIGNAL = _redist_signal()


# ── 제어 적용 여부 탐지 ─────────────────────────────────────────
#   소켓이 살아 있고 feeder 에 armed 로 등록돼도 제어가 실제로 걸렸다는 보장은 없음
#     예) 워크로드가 `LD_PRELOAD=<다른 라이브러리>:libbless.so` 로 실행되고 그 라이브러리가 libcudart 를
#         직접 잡으면, libbless 는 적재되지만 cudaLaunchKernel 후킹이 걸리지 않음
#     이 경우 소켓 · feeder 지표는 정상이고, 게이트를 통과한 커널 수만 0 으로 남음
#   기본 꺼짐. 탐지 후 경고만 출력하며 배치를 막지 않음
CTLCHECK_ON = os.environ.get("KRAKEN_CTLCHECK", "0") == "1"
CTLCHECK_EVAL_TICKS = int(os.environ.get("KRAKEN_CTLCHECK_TICKS", "200"))


def _ctlcheck_grace_s():
    """유예 시간 — 소켓 등장 후 첫 커널을 기다리는 시간.

    근거:
      · 소켓 등장(libbless init, 첫 CUDA 호출) → 첫 커널까지 1초 미만
      · 모델 로드(수십 초) 중에도 소켓이 생성됨
    기본 30 s — 모델 로드 시간보다 길게 두어, CPU 전처리가 긴 워크로드에서도 오탐이 없도록 함
    (탐지는 로그만 출력하므로 늦게 탐지하는 비용은 작음)
    """
    try:
        return max(1.0, float(os.environ.get("KRAKEN_CTLCHECK_GRACE_S", "30")))
    except ValueError:
        return 30.0


CTLCHECK_GRACE_S = _ctlcheck_grace_s()


def _ctl_warn(msg):
    print(f"[feeder][제어미적용] {msg}", flush=True)


def _redist_cap_ticks():
    """결정 지평(잔량 클램프 상한)의 tick 수.

    HOLD 와 분리하는 이유:
      (ㄱ) 히스테리시스 — 같은 판정이 연속 N 회여야 전환 (왕복 방지)
      (ㄴ) 결정 지평   — 잔량 클램프 `cap = per_tick × HOLD × win`
      두 값을 묶으면 HOLD 를 낮출 때 진동이 크게 늘고 총처리량이 떨어지므로, 지평만 따로 조정할 수 있게 함

    기본값은 기존 동작(`HOLD × win` = 125 tick = 1.25초)과 같음. 변경은 설정으로 함
    """
    raw = os.environ.get("KRAKEN_REDIST_CAP_TICKS")
    if raw is None:
        return REDIST_HOLD * REDIST_EVAL_TICKS
    try:
        v = int(raw)
    except ValueError:
        v = 0
    if v <= 0:
        # 해석 실패 시 경고 후 기본값 사용
        _redist_warn(f"KRAKEN_REDIST_CAP_TICKS={raw!r} 를 해석할 수 없다(양의 정수) → "
                     f"기본값 HOLD×win={REDIST_HOLD * REDIST_EVAL_TICKS} 사용")
        return REDIST_HOLD * REDIST_EVAL_TICKS
    return v




_REDIST_WARNED = set()


def _redist_warn(msg):
    """경고 출력 — 같은 사유는 1회만."""
    if msg not in _REDIST_WARNED:
        _REDIST_WARNED.add(msg)
        print(f"[feeder][경고] 재분배: {msg}", flush=True)


# 결정 지평 확정 — 경고 헬퍼 정의 이후에 수행 (폴백 시 경고 출력)
REDIST_CAP_TICKS = _redist_cap_ticks()

# 시간축 WC — 기본 꺼짐. 켜면 feeder 가 tick 마다 armed 테넌트에
#   "다른 armed 테넌트가 직전 tick 에 커널을 실행했는가"를 peer_idle 0|1 로 전송함
#   관측 소스 = 재분배 판정과 같은 time_stats(kernels 누적)
TIME_WC_ON = os.environ.get("KRAKEN_TIME_WC", "0") == "1"


def _send(sock_path, msg):
    """libbless 제어 소켓으로 전송 (SOCK_DGRAM, 단방향)."""
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        s.sendto(msg.encode(), sock_path)
        s.close()
        return True
    except OSError:
        return False


# ── 로그 읽기: 끝에서부터 ───────────────────────────────────────
#   테넌트 로그(feed.log)에는 time_stats · gate_stats 응답이 계속 추가됨. 충전 루프(10 ms)가
#   파일 크기의 영향을 받지 않도록 끝 4 KB → 64 KB → 전체 순으로 넓혀 가며 마지막 일치를 찾음.
#   마지막 줄만 필요하므로 결과는 전체를 읽은 것과 같음
_LOG_TAILS = (4096, 65536)


# 테넌트 통계 로그의 상한(하루 약 10 MB 증가). 초과 시 마지막 줄만 남기고 비움
#   (libbless 는 append 로 열어 두므로 이어서 기록됨)
FEED_LOG_MAX = 4 * 1024 * 1024


def _trim_log(path, limit=None):
    """상한을 넘었으면 마지막의 온전한 줄들(끝 4 KB)만 남김. 반환: 줄인 뒤 크기 또는 None(변경 없음)."""
    try:
        if os.path.getsize(path) <= (FEED_LOG_MAX if limit is None else limit):
            return None
        with open(path, "rb") as f:
            f.seek(-4096, os.SEEK_END)
            tail = f.read().split(b"\n", 1)[1]          # 앞의 잘린 줄은 버림
        os.truncate(path, 0)
        with open(path, "ab") as f:                     # 그 사이 libbless 가 추가한 줄은 뒤에 이어짐
            f.write(tail)
        return os.path.getsize(path)
    except (OSError, IndexError):
        return None


def _tail_search(logpath, finder):
    """파일 끝에서부터 넓혀 가며 finder(text) 가 None 이 아닌 값을 반환할 때까지 읽음."""
    with open(logpath, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        for tail in _LOG_TAILS + (size,):
            n = min(size, tail)
            f.seek(size - n)
            got = finder(f.read(n).decode("utf-8", "replace"))
            if got is not None or n >= size:
                return got
    return None


def read_gate_stats(logpath):
    """libbless gate_stats 출력 줄 파싱.

    형식: "gate_count=<n> gate_total_us=<us> gate_max_us=<us>"
    BLESS_GATE_METRICS 가 꺼져 있으면 줄이 없어 None 을 반환함(정상)."""
    def _find(txt):
        last = None
        for line in txt.splitlines():
            # 첫 줄은 잘려 있을 수 있으므로 줄 머리가 맞는 것만 사용함
            if line.startswith("gate_count=") and "gate_max_us=" in line:
                last = line
        return last
    try:
        last = _tail_search(logpath, _find)
        if not last:
            return None
        kv = dict(p.split("=", 1) for p in last.split())
        return (int(kv["gate_count"]), int(kv["gate_total_us"]),
                int(kv["gate_max_us"]))
    except Exception:
        return None


# libbless 의 잔여 크레딧(time_credit)을 직접 읽는 경로는 없음
#   - libbless 는 time_stats 응답 중 전체 필드(time_credit 포함)는 stderr 에,
#     로그 파일에는 "total=<μs> kernels=<n>" 두 값만 기록함
#   - stderr 은 워크로드 컨테이너 내부이므로 컨트롤러가 읽을 수 없음
#   → 피더가 부여량(Σtime_add) − 사용량(Δtotal) 으로 잔량을 재구성함
#     (libbless 내부 회계와 같은 양: credit 은 time_add 로 늘고 커널 실행 시간만큼 줄며,
#      total_time_us 는 같은 실행 시간을 더함)


_TS_RE = re.compile(r"total=(-?\d+) kernels=(\d+)")


def read_time_stats(logpath):
    """테넌트 stderr 로그의 마지막 'total=<μs> kernels=<n>'.
    끝에서부터 읽음(_tail_search)."""
    def _find(txt):
        m = _TS_RE.findall(txt)
        return (int(m[-1][0]), int(m[-1][1])) if m else None
    try:
        return _tail_search(logpath, _find)
    except OSError:
        return None


class TimeCreditFeeder:
    """상주 피더 스레드. send_fn/clock 주입 가능 (단위 테스트 mock 용)."""

    def __init__(self, env_scale=DEFAULT_ENV_SCALE, send_fn=_send,
                 sleep_fn=time.sleep):
        self._lock = threading.Lock()
        self._tenants = {}        # name -> {sock, log, ratio, armed}
        self._history = []        # 재설정 이력 [{t, ratios, reason}]
        self._last_sample = {}    # name -> (total_us, kernels, t)
        self._last_gate = {}      # name -> (count, total_us, max_us)
        # 재분배 상태 — name -> {hungry, streak, since}
        self._redist_state = {}
        self._redist_extra = {}   # 직전 평가에서 확정한 가산분(μs)
        self._redist_eval_t = 0.0
        self._redist_last = {}    # 관측용 스냅샷(로그·status 노출)
        self._redist_probe_due = False
        self._granted = {}        # name -> 누적 부여 예산(μs)
        self._redist_win = {}     # name -> (granted_cum, charged_cum) 직전 평가창
        self._redist_trace = []   # 배분값 시간 궤적
        # name -> {t_seen, kernels, applied, warned}
        self._ctl = {}
        self._ctl_eval_t = 0.0
        self._ctl_probe_due = False
        # name -> {"expire": 만료 시각, "reason": 사유}
        #   (계약값은 여기 저장하지 않음 — 기준은 t["contract"] 하나)
        self._ratio_lease = {}
        self._lease_restores = []       # 복귀 이력 최근분 (관측 가능성)
        self._lease_restore_total = 0   # 복귀 누적 횟수
        # 테넌트 소켓 전송 순서를 직렬화하는 잠금(충전 · 무장 · 프로브) — 크레딧 회계용
        self._send_lock = threading.Lock()
        self._env_scale = float(env_scale)
        self._env_policy = "strict"   # 기본값 = strict
        self._send = send_fn
        self._sleep = sleep_fn
        self._stop = threading.Event()
        self._thread = None

    # ---- 봉투 정책 ----
    def set_env_policy(self, policy, reason=""):
        if policy not in ENV_POLICIES:
            raise ValueError(f"unknown env_policy {policy!r} — {ENV_POLICIES}")
        with self._lock:
            self._env_policy = policy
            self._history.append({"t": round(time.time(), 3),
                                  "env_policy": policy, "reason": reason})

    # ---- 테넌트 관리 ----
    def register(self, name, sock_path, log_path, time_ratio, resource="gpu"):
        """등록. Σratio 검증:

        기본(strict)은 Σ > 1 등록을 거부하지 않고 budgets() 의 denom=max(1,Σ) 정규화로 봉투를 보호하며,
        Σ > 1 이 되는 등록은 이력에 경고로 남김.
        relaxed / capped 정책에서는 Σt > 1 이 정상(피해자 t=1.0 미무장 경로)이므로 경고하지 않음.
        """
        with self._lock:
            # 봉투는 자원 종류별임(budgets) — 다른 자원의 몫은 합산하지 않음
            others = sum(t["ratio"] for n, t in self._tenants.items()
                         if n != name and t.get("resource", "gpu") == str(resource))
            if (self._env_policy == "strict"
                    and others + float(time_ratio) > 1.0 + 1e-9):
                self._history.append(
                    {"t": round(time.time(), 3),
                     "warning": f"strict 봉투에서 Σratio="
                                f"{others + float(time_ratio):.4f} > 1.0 등록"
                                f" — budgets 정규화로 방어됨 (완화 규약은 "
                                f"env_policy opt-in, 시험)",
                     "tenant": name})
            # resource: "gpu"(libbless 직접) | "npu"(npu-proxy 대행)
            #   채널 · 명령 · 회계가 같으므로 feeder 동작은 자원 종류와 무관 (태그는 관측용)
            #   NPU 는 PE 가 배타 단위이므로 시간 축만 사용함
            # 계약값을 적용값과 별도로 보관함
            #   계약값은 등록 · 재등록으로만 변경되고, 간섭 제어 · 적응형 · 재분배는 ratio(적용값)만 변경함
            #   재기동 복원(RestoreAllocations)도 이 경로를 거치므로 복원 시 계약값이 올바르게 설정됨
            self._tenants[name] = {"sock": sock_path, "log": log_path,
                                   "ratio": float(time_ratio),
                                   "contract": float(time_ratio),
                                   "armed": False,
                                   "resource": str(resource)}
            # 재등록 = 계약 변경 — 이전 임대를 지움 (남기면 만료 시 이전 값으로 복귀함)
            self._ratio_lease.pop(name, None)

    def _ctl_forget(self, name):
        """해제 시 판정 상태 초기화 (devID 재사용 시 이전 상태 혼입 방지)."""
        self._ctl.pop(name, None)

    def _redist_forget(self, name):
        """테넌트 해제 시 재구성 상태 초기화 (다음 테넌트에 이전 상태 혼입 방지)."""
        self._redist_state.pop(name, None)
        self._redist_win.pop(name, None)
        self._granted.pop(name, None)
        self._redist_extra.pop(name, None)

    def deregister(self, name):
        with self._lock:
            self._tenants.pop(name, None)
            self._last_sample.pop(name, None)
            self._redist_forget(name)
            self._ctl_forget(name)
            # 임대도 함께 삭제 — 남기면 같은 devID 를 받은 다음 파드의 몫이 이전 계약값으로 복귀함
            self._ratio_lease.pop(name, None)

    def arm(self, name):
        """게이트 무장 (time_mode 1 + time_credit 0)."""
        with self._lock:
            t = self._tenants[name]
            t["armed"] = True
        track = (REDIST_ON and REDIST_SIGNAL == "credit"
                 and t.get("resource", "gpu") == "gpu")
        # 크레딧 회계의 기준 — `time_credit 0` 과 충전(time_add) 집계의 순서가 어긋나지 않도록
        #   전송 순서를 잠금으로 직렬화함(_run 의 충전 · 프로브와 같은 잠금)
        with self._send_lock:
            off0 = 0
            if track:
                try:
                    off0 = os.path.getsize(t["log"])
                except OSError:
                    off0 = 0          # 로그가 아직 없으면 처음부터 무장 이후 구간임
            self._send(t["sock"], "time_mode 1")
            self._send(t["sock"], "time_credit 0")
            # 긴급 등급의 크레딧 대출 한도 = 충전 1주기분.
            #   libbless 기본값과 같은 값을 명시적으로 전달해 두 설정이 일치하도록 함
            self._send(t["sock"], "urgent_limit %d" % int(TICK_S * 1e6))
            if track:
                # 크레딧을 0 으로 맞춘 직후의 청구 누계(T0)를 로그에 남김 — 무장 뒤 첫 줄이 기준임
                self._send(t["sock"], "time_stats")
                t["cr"] = {"off0": off0, "T0": None, "g": 0, "g_probe": 0,
                           "probe_size": off0, "prev_total": None, "credit": None,
                           "t_arm": time.time()}

    def release(self, name):
        """게이트 해제 = unlimited (gate_off: time_credit -1)."""
        with self._lock:
            t = self._tenants.get(name)
            if t:
                t["armed"] = False
                t.pop("cr", None)     # 무제한 상태에서는 크레딧 회계가 성립하지 않음 — 재무장 시 다시 설정함
        if t:
            self._send(t["sock"], "time_credit -1")

    # ---- 목표 변경 (재설정 경로) ----
    def set_ratios(self, ratios, reason="", lease_s=None):
        """time_ratio(적용값) 실행 중 변경 — 다음 tick 부터 반영.

        모든 재설정에 만료가 적용됨. 갱신이 끊기면 feeder 가 계약값(등록 시점 몫, t["contract"])으로 복귀함.
        같은 값으로 다시 호출하면 만료가 연장됨.

          lease_s=None  → 기본 만료 RATIO_LEASE_DEFAULT_S (임대를 모르는 호출자도 무기한 고정되지 않음)
          lease_s>0     → 지정 값 (closed_loop 등)
          lease_s<=0    → 무기한 — 재설정 자체가 새 계약인 경우(계약 재정규화 등)에만 사용, 이력에 기록됨
        """
        now = time.time()
        with self._lock:
            for name, r in ratios.items():
                if name not in self._tenants:
                    continue
                if lease_s is not None and float(lease_s) <= 0:
                    # 무기한 재설정 — 임대 없음. 기존 임대가 있으면 삭제함
                    #   (무기한 재설정이 새 기준이므로 이전 만료가 덮어쓰면 안 됨)
                    self._ratio_lease.pop(name, None)
                else:
                    ttl = float(lease_s) if lease_s else RATIO_LEASE_DEFAULT_S
                    self._ratio_lease[name] = {
                        "expire": now + ttl, "reason": reason}
                self._tenants[name]["ratio"] = float(r)
            self._history.append({"t": round(now, 3),
                                  "ratios": dict(ratios), "reason": reason,
                                  "lease_s": lease_s})

    def release_ratio_lease(self, names=None):
        """임대 해제 — 계약값으로 즉시 복귀. 정상 종료 경로에서 호출함."""
        return self._expire_leases(force=names)

    def _expire_leases(self, force=None):
        """만료된(또는 force 로 지정된) 임대를 계약값으로 복귀시킴.

        복귀 기준은 임대 시점 스냅샷이 아니라 현재 계약값 t["contract"] — 재등록으로 계약이 바뀌어도 최신 계약으로 복귀함.
        복귀는 즉시 전량 수행함 (단계적 복귀 없음).
        """
        now = time.time()
        restored = []
        with self._lock:
            for name in list(self._ratio_lease):
                lz = self._ratio_lease[name]
                due = (force is not None and (force is True or name in force)) or \
                      (lz.get("expire") is not None and now >= lz["expire"])
                if not due:
                    continue
                t = self._tenants.get(name)
                if t is not None:
                    was = t["ratio"]
                    contract = t.get("contract", lz.get("contract", was))
                    t["ratio"] = contract
                    restored.append({"t": round(now, 3), "tenant": name,
                                     "from": was, "to": contract,
                                     "reason": lz.get("reason", ""),
                                     "cause": "force" if force else "expired"})
                del self._ratio_lease[name]
            self._lease_restore_total += len(restored)
        for r in restored:
            self._lease_restores.append(r)
            # 복귀 사실을 로그로 남김
            print(f"[feeder] 몫 임대 만료 복귀: {r['tenant']} "
                  f"{r['from']} → {r['to']} (사유={r['reason']!r} {r['cause']})",
                  flush=True)
        del self._lease_restores[:-100]     # 이력 길이 제한 (전체 수는 total 로 집계)
        return restored

    # ── weight 변환부 ───────────────────────────────────────
    # 배선과 변환 규칙을 분리함 — 몫 모델(예약형 / 비례형)은 외부 계층과 협의 중이므로 배선만 제공함
    #   현재 규칙: effective_ratio = ratio(LSU 비례) × weight
    #   기본값 1.0 — weight 미설정 시 기존 LSU 비례 동작을 유지함
    #   규칙 확정 시 이 함수만 교체함
    @staticmethod
    def _apply_weight(ratio, weight):
        return ratio * weight

    def set_weights(self, weights):
        """controller 가 /policy/weights 수신 시 전달함.

        weights: {tenant_id: float}. 포함되지 않은 테넌트는 1.0 (기존 LSU 비례 유지).
        feeder 는 SHM 을 직접 읽지 않음 — 판독은 controller 가 담당하고 feeder 는 분배만 수행함."""
        with self._lock:
            self._weights = dict(weights or {})
            self._w_ver = getattr(self, "_w_ver", 0) + 1

    def budgets(self):
        """이번 tick 의 테넌트별 time_add 예산(μs) — in-envelope 분배.

        불변식: Σbudget ≤ TICK×1e6×env_scale
        분모는 max(1, Σratio) — Σ ≤ 1 이면 ratio 를 절대 duty 로 해석, Σ > 1 이면 비례 정규화
        ratio 에 weight 를 곱한 유효 비율로 분배함

        유휴 몫 재분배(선택 기능, 기본 꺼짐):
          Σ < 1 이면 1−Σ 만큼이 배정되지 않으므로, 이 남는 몫을 추가 사용 의사가 있는 테넌트에게 배분함
        """
        with self._lock:
            w = getattr(self, "_weights", {})
            # 자원 종류별 봉투 — "gpu" 가 아닌 자원은 같은 resource 끼리 따로 계산함
            #   (GPU 테넌트만 있으면 아래 GPU 경로의 결과는 달라지지 않음)
            other = {}
            for n, t in self._tenants.items():
                if t["armed"] and t.get("resource", "gpu") != "gpu":
                    other.setdefault(t["resource"], {})[n] = t
            obud = {}
            for res, grp in other.items():
                oeff = {n: self._apply_weight(t["ratio"], w.get(n, 1.0)) for n, t in grp.items()}
                otot = sum(oeff.values())
                if otot <= 0:
                    continue
                opool = TICK_S * 1e6 * NPU_POOL_SCALE
                for n in grp:
                    obud[n] = max(1, int(opool * oeff[n] / max(1.0, otot)))
            armed = {n: t for n, t in self._tenants.items()
                     if t["armed"] and t.get("resource", "gpu") == "gpu"}
            eff = {n: self._apply_weight(t["ratio"], w.get(n, 1.0))
                   for n, t in armed.items()}
            tot = sum(eff.values())
            if tot <= 0:
                return obud
            pool = TICK_S * 1e6 * self._env_scale
            denom = max(1.0, tot)
            base = {n: max(1, int(pool * eff[n] / denom)) for n in armed}
            base.update(obud)
            if not REDIST_ON or denom > 1.0:
                # 꺼짐이거나 Σ > 1(남는 몫 없음) → 기존 동작
                return base
            # 게이트를 해제한(미무장) 테넌트의 계약 몫은 남는 몫에 포함하지 않음.
            #   Colocation 조합(compute 무장 + memory 해제)에서 1-Σ(무장) 에는 memory 의 계약 몫이 포함되므로,
            #   이를 compute 에 더하면 memory 를 보호하는 제한이 사라짐.
            #   재분배 대상은 어느 테넌트에도 계약되지 않은 몫뿐임
            reserved = sum(
                self._apply_weight(t.get("contract", t["ratio"]), w.get(n, 1.0))
                for n, t in self._tenants.items()
                if not t["armed"] and t.get("resource", "gpu") == "gpu")
            # 재분배는 GPU 봉투 안에서만 적용함(NPU 게이트는 자체적으로 work-conserving)
            extra = self._redistribute(armed, eff, tot, pool, reserved)
            if not extra:
                return base
            return {n: base[n] + extra.get(n, 0) for n in base}

    def _redistribute(self, armed, eff, tot, pool, reserved=0.0):
        """남는 몫을 추가 사용 의사가 있는 테넌트에게 분배함.

        reserved = 미무장 테넌트의 계약 몫 합. 남는 몫에서 제외함

        의사 판단 = 잔여 크레딧. gate_count 는 몫이 클수록 늘어나는 특성이 있어 사용하지 않음.
          libbless 의 time_credit 은 컨테이너 밖에서 읽을 수 없으므로 feeder 가
          충전량(Δ Σtime_add) − 사용량(Δcharged) 으로 평가창의 잔량을 계산함
        진동 방지 — 제어가 관측을 바꾸어 판정이 흔들리지 않도록 세 가지 조건을 둠:
            (ㄱ) 판정은 tick 이 아니라 REDIST_EVAL_TICKS 주기로만 수행함
            (ㄴ) 연속 REDIST_HOLD 회 같은 판정이어야 상태를 바꿈
            (ㄷ) 바꾼 뒤 REDIST_DWELL 평가주기 동안은 다시 바꾸지 않음
        분배 비율 = 원래 몫에 비례. 균등 분배는 작은 몫과 큰 몫이 같은 여유를 받아 계약 순서가 바뀔 수 있음
        최소 보장: 이 함수는 가산분만 반환하므로 base 를 줄이지 않음. 총합도 봉투를 넘지 않음:
            Σbase + Σextra ≤ pool·Σeff + pool·(1-Σeff) = pool.
        """
        idle = 1.0 - tot - reserved
        if idle <= 1e-6:
            # 남는 몫 없음 — 직전 평가의 가산분을 회수함(새 테넌트의 계약 몫을 침범하지 않도록 함).
            #   관측 스냅샷도 평가 주기로 갱신해 /feeder/status 의 redist.last 가 이전 작업의 값으로 남지 않게 함.
            #   Σ>1(오버커밋)에서는 이 함수가 호출되지 않으므로 last.t 가 갱신되지 않음
            now = time.time()
            if self._redist_extra or (now - self._redist_eval_t) >= REDIST_EVAL_TICKS * TICK_S:
                self._redist_eval_t = now
                self._redist_extra = {}
                self._redist_last = {"t": round(now, 3), "idle": 0.0,
                                     "reserved": round(reserved, 4),
                                     "want": [], "extra_us": {}}
            return {}
        now = time.time()
        if (now - self._redist_eval_t) < REDIST_EVAL_TICKS * TICK_S:
            # 평가 주기 밖 — 직전 확정분을 유지함
            cached = {n: v for n, v in self._redist_extra.items() if n in armed}
            # 직전 평가 후 남는 몫이 줄었으면(테넌트 합류 · 미무장 전환) 다음 평가를 기다리지 않고
            #   즉시 남는 몫 안으로 줄임 — 불변식 Σbase + Σextra ≤ pool·(1 − reserved) 를 평가 주기 사이에도 유지함
            lim = pool * idle
            s = sum(cached.values())
            if s > lim + 1:
                cached = {n: int(v * lim / s) for n, v in cached.items()}
            return cached
        self._redist_eval_t = now
        self._redist_probe_due = True     # 이번 평가 후 한 번만 프로브
        win = max(1, REDIST_EVAL_TICKS)
        # streak / hungry 를 궤적에 함께 기록 — 전환되지 않은 이유(streak 초기화)를 확인할 수 있게 함
        want, slack_us, allow_us, dbg = [], {}, {}, {}
        cap_us = 0
        for n, t in (armed.items() if REDIST_SIGNAL == "credit" else ()):
            # 실제 크레딧 잔량으로 판정함(REDIST_SIGNAL 참조)
            state = self._redist_state.setdefault(
                n, {"hungry": False, "streak": 0, "since": 0.0})
            per_tick = pool * eff[n]
            low = per_tick * REDIST_HUNGRY_FRAC          # 하한: 한 틱 분 충전량
            ev = self._credit_eval(n, t)
            if ev is None:
                state["hungry"] = False
                dbg[n] = {"streak": 0, "hungry": False, "cur": False, "credit": None}
                continue
            c, dc, inflight, fresh = ev
            # 상한 = 결정 지평(cap)만큼 쌓인 상태. 단, 가산분 없이 연속 실행할 때 제어 지연(평가주기 2회)
            #   동안 소모되는 양보다 크게 둠 — 작으면 가산분을 회수하자마자 소진되어 작업이 멈춤
            high = max(per_tick * REDIST_CAP_TICKS,
                       2 * REDIST_EVAL_TICKS * (pool - per_tick) + low)
            if fresh:
                if not state["hungry"]:
                    # 소진되었거나, 현재 소모 속도로 제어 지연(평가주기 2회) 안에 소진될 때
                    if c <= low or (dc < 0 and c + 2 * dc <= low):
                        state["hungry"], state["since"] = True, now
                elif c >= high and not inflight:
                    # 충전분이 쌓임 = 여유 있음. 단, 커널은 실행 중이고 청구만 아직 반영되지 않은 구간
                    #   (긴 배치 — 청구는 배치 종료 시 한꺼번에 반영됨)은 여유로 보지 않음
                    state["hungry"], state["since"] = False, now
            slack_us[n] = int(c)
            allow_us[n] = int(low)
            cap_us = int(high)
            dbg[n] = {"streak": 0, "hungry": state["hungry"], "cur": bool(c <= low),
                      "credit": int(c), "low": int(low), "high": int(high),
                      "inflight": bool(inflight), "fresh": bool(fresh)}
            if state["hungry"]:
                want.append(n)
        for n, t in (armed.items() if REDIST_SIGNAL != "credit" else ()):
            st_ts = read_time_stats(t["log"])
            state = self._redist_state.setdefault(
                n, {"hungry": False, "streak": 0, "since": 0.0})
            if st_ts is None:
                # 읽기 실패 시 '추가 사용 의사 없음'으로 처리하지 않고 대상에서 제외하고 경고함
                _redist_warn(f"{n}: charged 를 읽지 못했다 → 재분배 대상 제외"
                             f" (log={t['log']}). time_stats 미발화 또는 경로 오류")
                state["hungry"] = False
                state["streak"] = 0
                self._redist_win.pop(n, None)
                continue
            g_cum, c_cum = self._granted.get(n, 0), st_ts[0]
            anchor = self._redist_win.get(n)
            if anchor is None:
                self._redist_win[n] = (g_cum, c_cum)
                continue          # 기준점만 설정하고 이번 창은 판정하지 않음
            bal = (g_cum - anchor[0]) - (c_cum - anchor[1])
            # 창 단위 차이가 아니라 누적 잔량을 사용함
            #   charged 는 배치 단위로 몰아서 갱신되어 창 단위 값이 크게 흔들리므로, 누적값으로 흔들림을 상쇄함
            # 단, 오래된 값이 판정을 지배하지 않도록 결정 지평(HOLD × 창) 분량의 부여량으로 양쪽을 제한함
            per_tick = pool * eff[n]
            # 결정 지평은 히스테리시스(HOLD)와 독립임
            cap = per_tick * REDIST_CAP_TICKS
            if abs(bal) > cap:
                signed = cap if bal > 0 else -cap
                self._redist_win[n] = (g_cum - signed, c_cum)   # 기준점 이동으로 제한 적용
                bal = signed
            # 판정 성격: 잔량이 누적값이므로 몫을 꾸준히 남기는 작업은 결국 임계를 넘어 대상에서 제외됨
            #   규칙 = 몫을 다 쓰지 못하는 작업에는 추가로 배분하지 않음 (임계 = tick 하나 분 부여량)
            allow = per_tick * REDIST_HUNGRY_FRAC   # tick 하나 분 부여량
            slack_us[n] = int(bal)
            allow_us[n] = int(allow)
            cap_us = int(cap)
            cur = (bal <= allow)
            if cur == state["hungry"]:
                state["streak"] = 0
            else:
                state["streak"] += 1
                if (state["streak"] >= REDIST_HOLD
                        and (now - state["since"])
                            >= REDIST_DWELL * REDIST_EVAL_TICKS * TICK_S):
                    state["hungry"] = cur
                    state["since"] = now
                    state["streak"] = 0
            dbg[n] = {"streak": state["streak"], "hungry": state["hungry"],
                      "cur": bool(cur)}
            if state["hungry"]:
                want.append(n)
        wtot = sum(eff[n] for n in want)
        out = ({n: int(pool * idle * eff[n] / wtot) for n in want}
               if wtot > 0 else {})
        self._redist_extra = out
        snap = {"t": round(now, 3), "idle": round(idle, 4),
                "reserved": round(reserved, 4), "signal": REDIST_SIGNAL,
                "slack_us": slack_us, "allow_us": allow_us, "state": dbg,
                "cap_ticks": REDIST_CAP_TICKS,
                "want": sorted(want), "extra_us": out}
        self._redist_last = snap
        self._redist_trace.append(snap)
        if len(self._redist_trace) > 4000:
            del self._redist_trace[:2000]
        return out

    def _credit_eval(self, n, t):
        """테넌트의 실제 크레딧 잔량(μs).
        반환 (잔량, 직전 판독 대비 변화, 미청구 배치 실행 여부, 신규 판독 여부) 또는 None.

        잔량 = (마지막 프로브 전송 시점까지의 충전 누계) − (해당 프로브의 청구 누계 − 무장 직후 청구 누계 T0).
        무장(arm) 시 크레딧을 0 으로 맞추므로 이 값은 libbless 내부의 크레딧과 같음.
        실행 중인 배치의 미청구분은 포함되지 않음(청구는 동기화 시점에 반영됨). 커널 수는 늘고 청구 누계가
          그대로이면 배치 실행 중으로 보고 호출자에게 알림.
        None = 기준 없음(로그 없음 · 무장 뒤 통계 줄 없음). 호출자가 재분배 대상에서 제외함."""
        cr = t.get("cr")
        if cr is None:
            _redist_warn(f"{n}: 크레딧 회계 기준이 없다(무장 기록 없음) → 재분배 대상 제외")
            return None
        if cr["T0"] is None:
            try:
                with open(t["log"], "rb") as f:
                    f.seek(cr["off0"])
                    m = _TS_RE.search(f.read(65536).decode("utf-8", "replace"))
            except OSError:
                m = None
            if m is None:
                if time.time() - cr["t_arm"] > 2 * REDIST_EVAL_TICKS * TICK_S + 1.0:
                    _redist_warn(f"{n}: 무장 뒤 통계 줄이 없다(log={t['log']}) → 재분배 대상 제외."
                                 f" time_stats 미발화 또는 경로 오류")
                return None
            cr["T0"] = int(m.group(1))
        st = read_time_stats(t["log"])
        if st is None:
            return None
        try:
            size = os.path.getsize(t["log"])
        except OSError:
            size = 0
        if size <= cr["probe_size"]:
            # 마지막 프로브의 응답이 아직 로그에 없음 — 이번 주기에는 판정하지 않음
            return (cr["credit"] if cr["credit"] is not None else 0.0, 0.0, False, False)
        total, kern = st
        prev = cr["prev_total"]
        inflight = (prev is not None and total == prev[0] and kern > prev[1])
        cr["prev_total"] = (total, kern)
        c = cr["g_probe"] - (total - cr["T0"])
        dc = (c - cr["credit"]) if cr["credit"] is not None else 0.0
        cr["credit"] = c
        return (c, dc, inflight, True)

    def _redist_probe(self, names):
        """다음 평가에서 읽을 크레딧 값을 libbless 가 로그에 기록하도록 요청함.

        (읽기 → 다음 프로브 순서이므로 항상 한 평가 주기 전 값을 사용 = 정착 시간 확보)"""
        with self._lock:
            ts = [self._tenants[n] for n in names if n in self._tenants]
        for t in ts:
            self._probe(t)

    def _probe(self, t):
        """time_stats 프로브 1회 전송. 전송 시점의 충전 누계를 함께 기록해
        응답(청구 누계)과 같은 시점의 충전량으로 잔량을 계산함(한 주기 지연 보정)."""
        with self._send_lock:
            cr = t.get("cr")
            if cr is not None:
                cr["g_probe"] = cr["g"]
                try:
                    cr["probe_size"] = os.path.getsize(t["log"])
                except OSError:
                    pass
            self._send(t["sock"], "time_stats")

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2.0)

    def _run(self):
        while not self._stop.is_set():
            if self._ratio_lease:
                self._expire_leases()
            bud = self.budgets()
            for name, b in bud.items():
                with self._lock:
                    t = self._tenants.get(name) or {}
                    sock = t.get("sock")
                if sock:
                    with self._send_lock:
                        ok = self._send(sock, f"time_add {b}")
                        cr = t.get("cr")
                        if cr is not None and ok is not False:
                            cr["g"] += b      # 실제로 전송한 충전만 집계함
                    if REDIST_ON:
                        self._granted[name] = self._granted.get(name, 0) + b
            # 아래 세 가지는 libbless(GPU) 테넌트 전용임. NPU 게이트 테넌트에는 보내지 않음:
            #   (ㄱ) time_stats 프로브마다 게이트 로그가 늘어남
            #   (ㄴ) CTLCHECK 는 커널 미증가를 미적용으로 판정하나, 요청이 없는 NPU 테넌트에서는 정상임
            #   (ㄷ) peer_idle 은 게이트가 지원하지 않는 명령임
            gbud = self._gpu_names(bud)
            if REDIST_ON and gbud and self._redist_probe_due:
                self._redist_probe_due = False
                self._redist_probe(gbud)
            if CTLCHECK_ON and gbud:
                self._ctlcheck(gbud)
            if TIME_WC_ON and len(gbud) >= 2:
                self._wc_push(gbud)
            self._sleep(TICK_S)

    def _gpu_names(self, names):
        with self._lock:
            return [n for n in names
                    if self._tenants.get(n, {}).get("resource", "gpu") == "gpu"]

    # ---- WC peer 유휴 신호 ----
    def _wc_push(self, names):
        """armed 테넌트별로 '다른 테넌트 유휴 여부'를 전송함.

        kernels 누적의 tick 간 증가분이 0 이면 해당 테넌트는 이번 tick 유휴로 봄.
        읽기 실패는 '활동 중'으로 처리함 (편승을 열지 않는 안전한 방향)."""
        if not hasattr(self, "_wc_kern"):
            self._wc_kern = {}
            self._wc_size = {}
        delta = {}
        with self._lock:
            infos = {n: dict(self._tenants.get(n, {})) for n in names}
            # 몫을 줄인(임대 중) 테넌트에는 편승을 허용하지 않음 — 허용하면 크레딧 없이 실행되어
            #   Feedback 의 축소 효과가 없어짐
            closed = {n for n in names if n in self._ratio_lease
                      and infos[n].get("ratio", 0) < infos[n].get("contract", 0) - 1e-9}
        for n in names:
            try:                      # 로그가 늘지 않았으면 값도 같음 — 틱마다 다시 읽지 않음
                sz = os.path.getsize(infos[n].get("log", ""))
            except OSError:
                sz = None
            if sz is not None and self._wc_size.get(n) == sz and n in self._wc_kern:
                delta[n] = 0
                continue
            self._wc_size[n] = sz
            st = read_time_stats(infos[n].get("log", ""))
            if st is None:
                delta[n] = 1          # 읽기 실패 = 활동 중으로 처리 (안전한 방향)
                continue
            k = st[1]
            delta[n] = k - self._wc_kern.get(n, k)
            self._wc_kern[n] = k
        for n in names:
            others_active = (n in closed
                             or any(delta[m] > 0 for m in names if m != n))
            sock = infos[n].get("sock")
            if sock:
                self._send(sock, f"peer_idle {0 if others_active else 1}")

    # ---- 제어 적용 여부 판정 ----
    def _ctlcheck(self, names):
        """armed 테넌트의 게이트 통과 커널 수가 실제로 증가하는지 확인함.

        읽은 뒤 다음 프로브를 보냄(재분배와 같은 순서) — 항상 한 주기 전 값을 사용하므로 정착 시간이 확보됨.
        """
        now = time.time()
        if (now - self._ctl_eval_t) < CTLCHECK_EVAL_TICKS * TICK_S:
            return
        self._ctl_eval_t = now
        with self._lock:
            tenants = {n: dict(self._tenants[n]) for n in names
                       if n in self._tenants}
        for n, t in tenants.items():
            st = self._ctl.setdefault(n, {"t_seen": now, "kernels": None,
                                          "applied": None, "warned": False})
            if self._ctl_probe_due:
                cur = read_time_stats(t["log"])
                k = cur[1] if cur else None
                if k is not None:
                    if k > 0:
                        if st["applied"] is not True:
                            st["applied"] = True
                        st["kernels"] = k
                    else:
                        st["kernels"] = 0
                        if (now - st["t_seen"]) > CTLCHECK_GRACE_S:
                            st["applied"] = False
                            if not st["warned"]:
                                st["warned"] = True
                                _ctl_warn(
                                    f"{n}: 소켓·등록은 정상인데 게이트 통과 커널이"
                                    f" {int(now - st['t_seen'])}s 동안 0 이다 —"
                                    " libbless 인터포지션이 안 걸린 것으로 본다."
                                    " LD_PRELOAD 앞에 다른 .so 가 있는지 확인하라"
                                    f" (log={t['log']})")
                elif (now - st["t_seen"]) > CTLCHECK_GRACE_S and not st["warned"]:
                    # 읽기 실패를 정상으로 처리하지 않음
                    st["warned"] = True
                    _ctl_warn(f"{n}: time_stats 를 읽지 못한다 — 판정 보류"
                              f" (log={t['log']})")
        # 다음 평가에서 읽을 값 요청
        self._ctl_probe_due = True
        with self._lock:
            ts = {n: self._tenants[n] for n in names if n in self._tenants}
        for n, t in ts.items():
            with self._send_lock:                 # 로그 상한 처리 — 크레딧 회계의 위치 기준도 함께 조정함
                sz = _trim_log(t["log"])
                if sz is not None:
                    if t.get("cr") is not None:
                        t["cr"]["probe_size"] = min(t["cr"]["probe_size"], sz)
                        t["cr"]["off0"] = 0 if t["cr"]["T0"] is None else t["cr"]["off0"]
                    getattr(self, "_wc_size", {}).pop(n, None)
            self._probe(t)

    def ctlcheck_status(self):
        return {"on": CTLCHECK_ON, "grace_s": CTLCHECK_GRACE_S,
                "eval_ticks": CTLCHECK_EVAL_TICKS,
                "tenants": {n: {"applied": v["applied"], "kernels": v["kernels"],
                                "age_s": round(time.time() - v["t_seen"], 1)}
                            for n, v in self._ctl.items()}}

    # ---- 상태 조회 (점유 측정) ----
    def sample_occupancy(self, settle_s=0.1):
        """time_stats 스냅샷 → 직전 샘플 대비 charged_us 점유 비율."""
        with self._lock:
            tenants = dict(self._tenants)
        for name, t in tenants.items():
            self._probe(t)
            # 게이트 전환 신호도 함께 요청함. libbless 가
            #   BLESS_GATE_METRICS=1 로 실행 중일 때만 gate_* 줄이 로그에 기록됨
            self._send(t["sock"], "gate_stats")
        self._sleep(settle_s)
        now = time.time()
        deltas = {}
        for name, t in tenants.items():
            st = read_time_stats(t["log"])
            if st is None:
                continue
            prev = self._last_sample.get(name)
            self._last_sample[name] = (st[0], st[1], now)
            if prev:
                deltas[name] = st[0] - prev[0]
        # 점유 비율은 같은 자원 안에서만 의미가 있음 — GPU 시간과 NPU 시간을 합산하지 않음
        rtot = {}
        for n, d in deltas.items():
            r = tenants[n].get("resource", "gpu")
            rtot[r] = rtot.get(r, 0) + d
        share = {n: round(d / rtot[tenants[n].get("resource", "gpu")], 4)
                 for n, d in deltas.items()
                 if rtot[tenants[n].get("resource", "gpu")] > 0}
        # 게이트 대기 신호 — 적응형 슬라이싱이 예산 부족과 예산 과다를
        #   구분하는 두 번째 축(사용률만으로는 구분할 수 없음)
        gate, gate_us = {}, {}
        for name, t in tenants.items():
            g = read_gate_stats(t["log"])
            if g is None:
                continue
            prev = self._last_gate.get(name)
            self._last_gate[name] = g
            if prev:
                gate[name] = g[0] - prev[0]      # 구간 내 전환 횟수 증가분
                gate_us[name] = g[1] - prev[1]   # 구간 내 게이트 대기 시간(μs)
        return {"charged_delta_us": deltas, "observed_share": share,
                "gate_wait": gate, "gate_wait_us": gate_us}

    def status(self):
        with self._lock:
            # ratio=적용값 · contract=계약값을 함께 표시 — 적용값과 계약값을 구분해 보여 줌
            tenants = {n: {"ratio": t["ratio"], "armed": t["armed"],
                           "contract": t.get("contract", t["ratio"]),
                           "sock": t["sock"],
                           "resource": t.get("resource", "gpu")}
                       for n, t in self._tenants.items()}
            hist = list(self._history[-20:])
        # 목표 지분은 같은 자원 봉투 안에서 계산함
        rtot = {}
        for t in tenants.values():
            if t["armed"]:
                rtot[t["resource"]] = rtot.get(t["resource"], 0.0) + t["ratio"]
        for n, t in tenants.items():
            tot = max(1.0, rtot.get(t["resource"], 0.0))
            t["target_share"] = round(t["ratio"] / tot, 4) if t["armed"] else None
        with self._lock:
            lease = {n: {"contract": self._tenants.get(n, {}).get("contract"),
                         "expires_in_s": round(v["expire"] - time.time(), 2)
                         if v.get("expire") else None,
                         "reason": v.get("reason", "")}
                     for n, v in self._ratio_lease.items()}
            restores = list(self._lease_restores[-10:])
            restore_total = self._lease_restore_total
        return {"tick_ms": TICK_S * 1000, "env_scale": self._env_scale,
                "time_wc": TIME_WC_ON,      # 유휴 편승 신호 전송 여부(파드 쪽은 env BLESS_TIME_WC)
                "npu_pool_scale": NPU_POOL_SCALE,
                "ratio_lease": lease, "lease_restores": restores,
                "lease_restore_total": restore_total,
                "lease_default_s": RATIO_LEASE_DEFAULT_S,
                "env_policy": self._env_policy,
                "tenants": tenants, "recent_resets": hist,
                # 재분배 관측 — 대상별 배분량
                "redist": {"on": REDIST_ON,
                           "signal": REDIST_SIGNAL,   # credit(실제 잔량) | slack(hold · dwell 은 이 방식에서만 사용함)
                           "hungry_frac": REDIST_HUNGRY_FRAC,
                           "hold": REDIST_HOLD, "dwell": REDIST_DWELL,
                           "eval_ticks": REDIST_EVAL_TICKS,
                           "cap_ticks": REDIST_CAP_TICKS,
                           "last": self._redist_last,
                           "trace": self._redist_trace[-200:]},
                # 제어 실제 적용 여부
                "ctlcheck": self.ctlcheck_status()}
