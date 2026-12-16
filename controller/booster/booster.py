"""Turnaround Booster — 종료 이벤트 구독 → 즉시 해지 → 재할당 준비.

트리거:
  - v1 트리거 = 신속 사후 감지 (vram_release, HIGH) — 프로세스 종료 직후 VRAM 해제 신호로 폴링 대기 없이 즉시 해지
  - idle_hold(LOW)는 관측 · 감사만 수행 (오탐 방지 — HIGH confidence 만 조치)
  - 종료 전 선제 해지는 주기성 기반 ETA 의 온라인화가 선행되어야 하므로 이후 과제

오탐 방지 (v1 규칙):
  ① confidence HIGH 만 조치  ② 조치 전 생존 재확인 1회 (/proc/<pid>, 대기 없음)
  pid 는 이벤트가 아니라 Booster 등록부에서 얻음 (vram_release 시점에는 프로세스가 이미 종료되어 이벤트 pids=[] 가 정상)

파이프라인 (단계별 타임스탬프 기록):
  t_detect(이벤트 수신 / 폴링 인지) → ① 생존 재확인 → ② feeder 정리(release + deregister)
  → ③ ledger 자원 반환 → ④ controller /deregister_by_id (로컬 HTTP, watcher.go 와 같은 경로)
  → ⑤ 재할당 준비: 대기 요청에 decide() → t_realloc_ready

mode="event" = TERM_PREDICTED 구독 (기본)
mode="poll"  = 비교 기준선 — 1.0s 폴링 (컨트롤러 idle 감지 루프와 같은 주기)
  파이프라인 ②~⑤ 는 두 모드가 같고 감지 방식만 다름 (단계별 비교용)
"""
import glob
import json
import socket
import os
import threading
import time
import urllib.request

POLL_BASELINE_S = 1.0   # 컨트롤러 idle 감지 루프와 같은 1초 간격


def _pid_alive(pid):
    return os.path.exists(f"/proc/{pid}")


def _sock_alive(pattern):
    """소켓 파일 존재가 아니라 연결 가능 여부로 판정함.

    파드가 SIGKILL 로 종료되면 libbless 가 소켓을 지우지 못해 파일이 남으므로,
    파일 존재만 보면 종료된 작업을 살아 있다고 판단해 회수하지 못함.
    device-plugin 의 `sockAlive()` 와 같은 판정 방식임.
    """
    for p in glob.glob(pattern):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            s.connect(p)
            s.send(b"ping")       # 리스너 없으면 ECONNREFUSED
            return True
        except OSError:
            continue
        finally:
            s.close()
    return False


def _alive(info):
    """생존 신호 — 하나라도 살아 있다고 하면 살아 있는 것으로 봄.

    pid 기반 재확인을 그대로 쓸 수 없는 경우:
      · Allocate 시점에는 워크로드 프로세스가 아직 없어 pid 를 알 수 없음
      · libbless 소켓명의 pid 는 컨테이너 pid 라 호스트 /proc 와 다름
      · MPS 환경에서 nvidia-smi 가 보고하는 pid 는 MPS 서버임
    따라서 pid 를 쓸 수 없는 경우 libbless 제어 소켓의 존재를 생존 신호로 사용함
    (bless_feeder 도 소켓 소멸을 해제 트리거로 사용함).
    pid=0(미상)을 종료로 판단하면 실행 중인 작업의 자원을 회수하게 되므로, 신호는 OR 로 결합하고
    신호가 하나도 없으면 종료로 판단하지 않음 (호출자가 armed 로 한 번 더 확인함).
    """
    sigs = []
    pid = int(info.get("pid") or 0)
    if pid > 0:
        sigs.append(_pid_alive(pid))
    ap = info.get("alive_path")
    if ap:
        sigs.append(_sock_alive(ap))
    if not sigs:
        return True              # 판단 근거 없음 → 살아 있는 것으로 봄 (보수적)
    return any(sigs)


class Booster:
    def __init__(self, feeder, ledger, decide_fn, subscriber_factory):
        """feeder / ledger: 기존 인스턴스 재사용. decide_fn: ratio.decide.

        subscriber_factory(events_path, handler) -> EventSubscriber."""
        self._feeder = feeder
        self._ledger = ledger
        self._decide = decide_fn
        self._sub_factory = subscriber_factory
        self._lock = threading.Lock()
        self._tenants = {}        # name -> {pid, gpu}
        self._pending = []        # 재할당 대기 요청 [{r, workload_class}]
        self._enabled = False
        self._mode = None
        self._base_url = None
        self._subscriber = None
        self._poll_thread = None
        self._poll_stop = threading.Event()
        self._arm_thread = None
        self._arm_stop = threading.Event()
        self.audit = []
        self.actions = []         # 완료된 해지 액션 (단계 타임스탬프)

    def _log(self, kind, **kw):
        with self._lock:
            self.audit.append({"t": round(time.time(), 6), "kind": kind, **kw})

    # ---- 등록 ----
    def register_tenant(self, name, pid, gpu, alive_path=None):
        """alive_path = 생존 신호 glob (예: <sockdir>/<devID>/bless-*.sock).

        등록 즉시 회수 대상이 되지 않음 — `armed=False` 로 시작하고, 생존 신호가 한 번 이상 관측된 뒤에만 무장됨.
        Allocate 시점에는 워크로드가 아직 시작되지 않아 신호가 없으므로, 이를 종료로 판단하면
        배정 직후의 작업을 회수하게 됨.
        """
        info = {"pid": int(pid or 0), "gpu": str(gpu),
                "alive_path": alive_path, "armed": False,
                "t_reg": round(time.time(), 6)}
        # 호출자가 pid 를 알고 등록하면 즉시 무장함 (등록자가 대상을 특정한 경우)
        # pid 를 모르는 자동 등록(Allocate, pid=0)은 생존 신호가 처음 보일 때까지 무장을 미룸
        if info["pid"] > 0:
            info["armed"] = True
        with self._lock:
            self._tenants[name] = info
        self._log("tenant_registered", tenant=name, pid=pid, gpu=gpu,
                  alive_path=alive_path)

    def deregister_tenant(self, name):
        """파드 종료 시 등록 해제 — devID 재사용 시 이전 등록 정보(pid / alive_path)로 판정하지 않도록 함."""
        with self._lock:
            existed = self._tenants.pop(name, None) is not None
        self._log("tenant_deregistered", tenant=name, existed=existed)
        return existed

    def _arm_loop(self):
        """생존 신호가 처음 보이면 무장. 무장 전에는 회수하지 않음."""
        while not self._arm_stop.is_set():
            with self._lock:
                items = list(self._tenants.items())
            for name, info in items:
                if info.get("armed"):
                    continue
                if _alive(info) and (info.get("pid") or info.get("alive_path")):
                    if info.get("alive_path") and not _sock_alive(info["alive_path"]):
                        continue          # 신호 없음 = 아직 시작 전
                    with self._lock:
                        if name in self._tenants:
                            self._tenants[name]["armed"] = True
                    self._log("tenant_armed", tenant=name)
            self._arm_stop.wait(0.5)

    def add_pending(self, r, workload_class):
        with self._lock:
            self._pending.append({"r": float(r),
                                  "workload_class": workload_class})
        self._log("pending_added", r=r, workload_class=workload_class)

    # ---- 활성/비활성 ----
    def enable(self, mode, events_path=None, base_url=None):
        self.disable()
        self._mode = mode
        self._base_url = base_url
        self._enabled = True
        self._arm_stop.clear()
        self._arm_thread = threading.Thread(target=self._arm_loop, daemon=True)
        self._arm_thread.start()
        if mode == "event":
            self._subscriber = self._sub_factory(events_path, self._on_event)
            self._subscriber.start()
        elif mode == "poll":
            self._poll_stop.clear()
            self._poll_thread = threading.Thread(target=self._poll_loop,
                                                 daemon=True)
            self._poll_thread.start()
        else:
            raise ValueError(f"mode ∈ {{event, poll}}: {mode!r}")
        self._log("enabled", mode=mode, events_path=events_path)

    def disable(self):
        self._enabled = False
        if self._subscriber:
            self._subscriber.stop()
            self._subscriber = None
        if self._poll_thread:
            self._poll_stop.set()
            self._poll_thread.join(timeout=2.0)
            self._poll_thread = None
        if self._arm_thread:
            self._arm_stop.set()
            self._arm_thread.join(timeout=2.0)
            self._arm_thread = None
        self._log("disabled")

    # ---- 감지: event 모드 ----
    def _on_event(self, e):
        t_detect = time.time()
        if not self._enabled or e.get("event") != "TERM_PREDICTED":
            return
        ev = e.get("evidence", {})
        if ev.get("confidence") != "HIGH":            # 오탐 방지 ①
            self._log("skip_low_confidence", basis=ev.get("basis"),
                      confidence=ev.get("confidence"))
            return
        tenant = self._match_tenant(e)
        if tenant is None:
            self._log("skip_no_match", gpu=e.get("gpu"), pids=e.get("pids"))
            return
        self._run_pipeline(tenant, t_detect, trigger="TERM_PREDICTED",
                           event_ts=e.get("ts"))

    def _match_tenant(self, e):
        """gpu 일치 (이벤트에 pids 가 있으면 pid 도 교차 확인). 모호하면 None."""
        with self._lock:
            cand = [n for n, v in self._tenants.items()
                    if v["gpu"] == str(e.get("gpu"))]
            if e.get("pids"):
                cand = [n for n in cand
                        if self._tenants[n]["pid"] in e["pids"]] or cand
        return cand[0] if len(cand) == 1 else None

    # ---- 감지: poll 모드 (비교 기준선) ----
    def _poll_loop(self):
        while not self._poll_stop.is_set():
            with self._lock:
                snapshot = dict(self._tenants)
            for name, v in snapshot.items():
                if v.get("armed") and not _alive(v):
                    self._run_pipeline(name, time.time(), trigger="poll_1s")
            self._poll_stop.wait(POLL_BASELINE_S)

    # ---- 해지 파이프라인 ----
    def _run_pipeline(self, tenant, t_detect, trigger, event_ts=None):
        with self._lock:
            info = self._tenants.get(tenant)
        if info is None:
            return
        act = {"tenant": tenant, "trigger": trigger, "event_ts": event_ts,
               "t_detect": round(t_detect, 6)}
        # ⓪ 무장 확인 — 생존 신호를 한 번도 보지 못한 테넌트는 회수하지 않음
        if not info.get("armed"):
            act["aborted"] = "not_armed"
            self._log("action_aborted_not_armed", **act)
            return
        # ① 생존 재확인 (오탐 방지 ②) — 즉시 1회, 대기 없음
        if _alive(info):
            act["aborted"] = "alive_recheck"
            self._log("action_aborted_alive", **act)
            return
        act["t_recheck"] = round(time.time(), 6)
        # ② feeder 정리 (프로세스가 종료된 상태이므로 release 전송 실패는 무해)
        self._feeder.release(tenant)
        self._feeder.deregister(tenant)
        act["t_feeder_done"] = round(time.time(), 6)
        # ③ ledger 자원 반환
        self._ledger.remove(tenant)
        act["t_ledger_done"] = round(time.time(), 6)
        # ④ controller 등록 해제 (watcher.go 와 같은 경로 — 로컬 HTTP)
        if self._base_url:
            try:
                req = urllib.request.Request(
                    self._base_url + "/deregister_by_id",
                    json.dumps({"tenant_id": tenant}).encode(),
                    {"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=5) as r:
                    act["deregister"] = json.loads(r.read())
            except Exception as ex:
                act["deregister"] = {"error": repr(ex)}
        act["t_dereg_done"] = round(time.time(), 6)
        # ⑤ 즉시 재할당 준비: 반환분으로 대기 요청 decide()
        with self._lock:
            pending = self._pending.pop(0) if self._pending else None
            self._tenants.pop(tenant, None)
        if pending:
            view = self._ledger.view()
            dec = self._decide(pending["r"], pending["workload_class"],
                               free_sm_ratio=view["free_sm_ratio"],
                               free_time_ratio=view["free_time_ratio"])
            act["realloc_decision"] = {"feasible": dec["feasible"],
                                       "s": dec["space_ratio"],
                                       "t": dec["time_ratio"],
                                       "rule": dec["rule_applied"]}
        act["t_realloc_ready"] = round(time.time(), 6)
        with self._lock:
            self.actions.append(act)
        self._log("action_done", **{k: act[k] for k in
                                    ("tenant", "trigger", "t_detect",
                                     "t_realloc_ready")})

    def status(self):
        with self._lock:
            return {"enabled": self._enabled, "mode": self._mode,
                    "tenants": dict(self._tenants),
                    "pending": list(self._pending),
                    "actions": self.actions[-30:],
                    "audit": self.audit[-40:]}
