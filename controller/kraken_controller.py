#!/usr/bin/env python3
# kraken_controller.py
# KRAKEN 컨트롤러 메인 진입점
#
# 역할:
#   1. SHM 생성 및 GPU 정보 초기화
#   2. HTTP API (기본 포트 8090) 제공
#   3. 테넌트 등록/해제, policy 제어, stats 조회
#   4. 백그라운드 idle 감지 루프 실행
#
# API:
#   POST /register        {"tenant_id", "virtual_sm", "virtual_mem_mb", "weight"}
#   POST /deregister      {"tenant_idx"}
#   GET  /status          전체 SHM 상태
#   GET  /tenants         등록된 테넌트 목록
#   POST /policy/weights  {"weights": [0.5, 0.5]}
#   POST /policy/round    {"duration_us": 100000}
#   POST /policy/equal    모든 테넌트 동일 가중치
#   POST /profiling/enter {"tenant_idx", "iter_count"}
#   POST /profiling/exit  {}
#
# 실행:
#   python3 kraken_controller.py --group default --port 8090

import argparse
import json
import signal
import sys
import threading
import time
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'shm'))
from kraken_shm import create_shm, get_gpu_info, MAX_TENANTS

from registry   import Registry
from allocator  import Allocator
from overcommit import OvercommitManager
from scheduler  import Scheduler
import loop_api   # 폐루프 배선 (feeder/lifecycle 라우트)

# ── 전역 상태 ─────────────────────────────────────────────────────────────────
_shm     = None
_mm      = None   # mmap 객체 (GC 방지용 참조 유지)
_registry = None
_allocator = None
_overcommit = None
_scheduler  = None
_group_id   = "default"


# ── HTTP 핸들러 ───────────────────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass   # 기본 로그 억제 (필요 시 활성화)

    def _send_json(self, data: dict, status: int = 200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, text: str, status: int = 200,
                   ctype: str = "text/plain; version=0.0.4; charset=utf-8"):
        # Prometheus text exposition 용
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length)) if length else {}

    def do_GET(self):
        # 폐루프 라우트 위임 (/priority/, /booster/ 추가)
        if self.path.startswith(("/feeder/", "/lifecycle/", "/events/", "/priority/",
                                 "/booster/", "/scanner/")):
            return loop_api.handle_get(self, self.path)
        if self.path == "/status":
            shm = _shm
            self._send_json({
                "group_id":          _group_id,
                "mode":              _scheduler.get_mode(),
                "policy_version":    _scheduler.get_policy_version(),
                "physical_sm":       shm.physical_sm_total,
                "physical_mem_mb":   shm.physical_mem_mb,
                "virtual_sm_total":  shm.virtual_sm_total,
                "virtual_mem_total_mb": shm.virtual_mem_total_mb,
                "round_duration_us": shm.policy.round_duration_us,
                "tenant_count":      shm.tenant_count,
            })
        elif self.path == "/tenants":
            self._send_json({"tenants": _registry.list_tenants()})
        elif self.path == "/stats":
            self._send_json({"stats": _scheduler.get_stats()})
        elif self.path.split("?")[0].rstrip("/") == "/capacity":
            # 가용 용량 조회 — catalog(배율 · 물리 LSU) + physical(shm) + feeder(slices) 조합
            #   K8s allocatable 대신 배율로 광고량을 산출함
            self._send_json(_capacity_response())
        elif self.path.split("?")[0].rstrip("/") == "/metrics":
            # Prometheus 지표 — /capacity 와 같은 소스 사용
            self._send_text(_metrics_response())
        elif self.path.split("?")[0].rstrip("/") == "/agent/advice":
            # 상주 Agent 의 최근 권고. Agent 는 같은 파드의 사이드카이며
            #   /var/lib/kraken(공유 hostPath)에 매 주기 한 건을 원자적으로 기록함
            self._send_json(*_agent_advice())
        else:
            self._send_json({"error": "not found"}, 404)

    def do_POST(self):
        body = self._read_json()

        # 폐루프 라우트 위임 (/priority, /urgent, /booster — 기존 /policy/priority(shm 기록, 폐기 예정)와 별개)
        if self.path.startswith(("/feeder/", "/lifecycle/", "/events/", "/subscribe",
                                 "/priority", "/urgent", "/booster/",
                                 "/scanner/")):
            return loop_api.handle_post(self, self.path, body)

        if self.path == "/register":
            try:
                tenant_id    = body["tenant_id"]
                virtual_sm   = int(body.get("virtual_sm", 40))
                virtual_mem  = int(body.get("virtual_mem_mb", 4096))
                weight       = float(body.get("weight", 1.0))
                idx = _registry.register(tenant_id, virtual_sm, virtual_mem, weight)
                env = _allocator.get_env_for_tenant(idx)
                self._send_json({"tenant_idx": idx, "env": env})
                print(f"[controller] 등록: {tenant_id} slot={idx} "
                      f"sm={virtual_sm} mem={virtual_mem}MB "
                      f"mode={_scheduler.get_mode()}")
            except Exception as e:
                self._send_json({"error": str(e)}, 400)

        elif self.path == "/deregister":
            try:
                idx = int(body["tenant_idx"])
                _registry.deregister(idx)
                self._send_json({"ok": True})
                print(f"[controller] 해제: slot={idx} mode={_scheduler.get_mode()}")
            except Exception as e:
                self._send_json({"error": str(e)}, 400)

        elif self.path == "/deregister_by_id":
            # Called by the Device Plugin pod watcher when a pod terminates.
            # Looks up the slot by tenant_id string (= device ID) and deregisters it.
            try:
                tenant_id = body["tenant_id"]
                idx = _registry.find_slot_by_tenant_id(tenant_id)
                if idx < 0:
                    self._send_json({"error": f"tenant_id not found: {tenant_id}"}, 404)
                    return
                _registry.deregister(idx)
                self._send_json({"ok": True, "tenant_idx": idx})
                print(f"[controller] 해제(by_id): {tenant_id} slot={idx} "
                      f"mode={_scheduler.get_mode()}")
            except Exception as e:
                self._send_json({"error": str(e)}, 400)

        elif self.path == "/policy/weights":
            weights = body.get("weights", [])
            _scheduler.set_weights(weights)
            # weight 를 feeder 까지 전달함
            #   SHM policy.weights 에만 기록하면 게이트를 조정하는 feeder 에 반영되지 않으므로 직접 전달함
            #   SHM 판독은 controller 가 담당하고 feeder 는 분배만 수행함
            wmap, unmapped = {}, 0
            try:
                shm = _scheduler.shm
                for i, wv in enumerate(weights[:shm.tenant_count]):
                    tid = shm.alloc[i].tenant_id.decode().rstrip("\x00")
                    if tid:
                        wmap[tid] = float(wv)
                    else:
                        unmapped += 1
                loop_api._feeder.set_weights(wmap)
            except Exception as e:
                # 실패 시 경고 출력
                print(f"[controller][경고] weight→feeder 배선 실패 err={e!r} "
                      f"→ feeder 는 LSU 비례만 적용한다(weight 무시).", flush=True)
            if unmapped:
                print(f"[controller][경고] weight {unmapped}건이 tenant_id 미매핑 — 무시됨.", flush=True)
            self._send_json({"ok": True, "version": _scheduler.get_policy_version(),
                             "feeder_weights": wmap})

        elif self.path == "/policy/round":
            dur = int(body.get("duration_us", 100_000))
            _scheduler.set_round_duration(dur)
            self._send_json({"ok": True})

        elif self.path == "/policy/equal":
            _scheduler.set_equal_weights()
            self._send_json({"ok": True})

        elif self.path == "/policy/priority":
            idx = int(body["tenant_idx"])
            pri = int(body["priority"])
            _scheduler.set_priority(idx, pri)
            self._send_json({"ok": True})

        elif self.path == "/profiling/enter":
            idx   = int(body.get("tenant_idx", 0))
            iters = int(body.get("iter_count", 5))
            _overcommit.enter_profiling(idx, iters)
            self._send_json({"ok": True})
            print(f"[controller] PROFILING 모드: slot={idx} iters={iters}")

        elif self.path == "/profiling/exit":
            _overcommit.exit_profiling()
            self._send_json({"ok": True, "mode": _scheduler.get_mode()})
            print(f"[controller] PROFILING 종료 → mode={_scheduler.get_mode()}")

        else:
            self._send_json({"error": "not found"}, 404)


# ── 가용 용량 (/capacity) ─────────────────────────────────
_CATALOG_PATH = os.environ.get("KRAKEN_CATALOG", "/etc/kraken/catalog.json")
_CAT_WARNED = False   # 폴백 경고는 1회만
_FEEDER_WARNED = False
_NODE_WARNED = False


def _node_name():
    """노드명 조회. KRAKEN_NODE 가 없으면 개발 노드명으로 폴백하고 경고를 출력함
    (다른 노드에 배포할 때 /capacity 의 node 필드가 틀리는 것을 알 수 있게 함)."""
    # KRAKEN_NODE_NAME(DaemonSet fieldRef)도 확인함 — 어느 노드에서든 정확한 이름 사용
    v = os.environ.get("KRAKEN_NODE") or os.environ.get("KRAKEN_NODE_NAME")
    if v:
        return v
    global _NODE_WARNED
    if not _NODE_WARNED:
        _NODE_WARNED = True
        print("[controller][경고] KRAKEN_NODE 미설정 → 기본값 'gpu-node-01' 사용. "
              "다른 노드라면 /capacity 의 node 필드가 틀린다.", flush=True)
    return "gpu-node-01"


def _capacity_response():
    """가용 용량 응답. 파드 내 catalog(배율 · physical_lsu) + shm + feeder(slices) 조합."""
    phys_lsu, factor, measured = 178, 1.0, True
    try:
        cat = json.load(open(_CATALOG_PATH))
        factor = float(cat.get("overcommit_factor", 1.0))
        devs = [d for d in cat.get("devices", {}).values() if d.get("measured")]
        if devs:
            phys_lsu = max(d["lsu"] for d in devs)
    except Exception as e:
        # 읽기 실패 시 대체값과 원인을 경고로 남김 (/capacity 와 실제 광고가 어긋나는 것을 알 수 있게 함)
        global _CAT_WARNED
        if not _CAT_WARNED:
            _CAT_WARNED = True
            print(f"[controller][경고] catalog 읽기 실패 path={_CATALOG_PATH} err={e!r} "
                  f"→ 기본값 폴백(physical_lsu=178, overcommit_factor=1.0). "
                  f"/capacity 가 실제 광고와 어긋날 수 있다.", flush=True)
    adv_lsu = round(phys_lsu * factor)
    try:
        tenants = loop_api._feeder.status().get("tenants", {})
    except Exception as e:
        # 읽기 실패 시 경고 — 비어 있으면 allocated_lsu · slices 가 0 으로 보고되어 실제 배치와 어긋남
        global _FEEDER_WARNED
        if not _FEEDER_WARNED:
            _FEEDER_WARNED = True
            print(f"[controller][경고] feeder status 조회 실패 err={e!r} "
                  f"→ tenants={{}} 폴백. /capacity 의 allocated_lsu·slices 가 "
                  f"실제 배치와 어긋난다.", flush=True)
        tenants = {}
    # NPU 요청 게이트의 테넌트도 같은 feeder 에 등록됨(resource "npu:<모델>").
    #   GPU 할당량 · GPU 슬라이스 집계에서는 제외함
    npu_tenants = {k: v for k, v in tenants.items() if v.get("resource", "gpu") != "gpu"}
    tenants = {k: v for k, v in tenants.items() if v.get("resource", "gpu") == "gpu"}
    allocated = sum(round(v.get("ratio", 0) * phys_lsu) for v in tenants.values())
    ratio = round(allocated / phys_lsu, 3) if phys_lsu else 0.0
    shm = _shm
    mem_cap_mb = getattr(shm, "physical_mem_mb", 97887)
    # mem_mb — Allocate 의 sliceSpec() 과 같은 식으로 계산:
    #   virtualMemMB = MemoryMB × units ÷ advertised (정수 나눗셈)
    #   units = round(ratio × physical). 실제 주입값(BLESS_MEM_QUOTA_MB)과 같은 산식
    # time_ratio(적용값) 옆에 contract_time_ratio(계약값, 등록 시점 몫)를 함께 노출함
    #   (간섭 제어 · 적응형이 조정한 값과 계약값을 구분)
    slices = [{"tenant": k, "compute_pct": round(v.get("ratio", 0) * 100, 1),
               "time_ratio": round(v.get("ratio", 0), 3),
               "contract_time_ratio": round(v.get("contract", v.get("ratio", 0)), 3),
               "mem_mb": (int(mem_cap_mb * round(v.get("ratio", 0) * phys_lsu)
                              // adv_lsu) if adv_lsu else 0),
               "armed": v.get("armed", False)}
              for k, v in tenants.items()]
    return {
        "schema_version": "1.0", "node": _node_name(),
        "devices": [{
            "uuid": _group_id, "kind": "gpu",
            "model": "NVIDIA RTX PRO 6000 Blackwell Server Edition",
            "capacity": {"physical_lsu": phys_lsu, "advertised_lsu": adv_lsu,
                         "overcommit_factor": factor, "allocated_lsu": allocated,
                         "allocation_ratio": ratio, "lsu_measured": measured},
            "memory": {"capacity_mb": getattr(shm, "physical_mem_mb", 97887),
                       "quota_divisor": "advertised_lsu",
                       # LSU당 메모리(MB) = capacity ÷ advertised
                       #   스케줄러가 `모델 VRAM ÷ 이 값` 으로 최소 LSU 를 계산할 수 있게 산식 입력을 제공함
                       #   배율이 바뀌면 자동으로 반영됨
                       "mb_per_lsu": (round(mem_cap_mb / adv_lsu, 1)
                                      if adv_lsu else None)},
            "slices": slices,
            "interference_hint": {"current_sigma_pct": ratio, "no_interference_below": 1.00,
                                  "interference_above": 1.40,
                                  "note": "100~140%는 victim 무게 의존 전이. 경량 저지연 victim ~130%까지 안전"},
        }],
        "npu": {"available_cores": _npu_available(),
                "request_rule": {"allowed_blocks": [1, 2, 4, 8], "alignment": "power_of_two_contiguous"},
                "lsu_measured": False,
                # 요청 게이트(시간 공유)로 나눠 사용하는 테넌트 — 몫은 슬롯 수 ÷ 10
                "time_shares": [{"tenant": k, "model": v["resource"].partition(":")[2] or None,
                                 "time_ratio": round(v.get("ratio", 0), 3),
                                 "contract_time_ratio": round(v.get("contract", v.get("ratio", 0)), 3),
                                 "armed": v.get("armed", False)}
                                for k, v in npu_tenants.items()]},
    }


# ── /metrics — Prometheus text exposition ──────────────────────
# 지표 이름 · 라벨은 연동 규격(A-4)을 따름
#
# 내보내지 않는 것 (값이 없으면 0 으로 채우지 않음):
#   - kraken_slice_retention_ratio — 간섭 제어(closed_loop)가 보고한 값만 노출
#   - kraken_remote_* — RemotePool CR 이 없거나 조회 실패 시 생략
#   - slice 의 pod · class 라벨 — watcher 기록(podref/class)이 없으면 라벨 생략 (빈 문자열 사용 안 함)
_REMOTE_WARNED = False


def _prom_escape(v):
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _slice_extra(tenant_id):
    """<sockDir>/<devID>/{class,podref} — watcher 가 미리 기록한 정보.

    controller 는 파드명을 알 수 없으므로(feeder 는 devID 만 보유) watcher 가 hostPath 에
    남긴 podref("<ns>/<name>/<container>")로 pod 라벨을 채움. 없으면 생략.
    """
    base = os.environ.get("KRAKEN_BLESS_SOCK_DIR", "/var/lib/kraken/socks")
    cls, pod = "", ""
    try:
        c = open(os.path.join(base, tenant_id, "class")).read().strip()
        if c in ("compute", "memory"):
            cls = c
    except Exception:
        pass
    try:
        parts = open(os.path.join(base, tenant_id, "podref")).read().strip().split("/")
        if len(parts) == 3:
            pod = parts[1]
    except Exception:
        pass
    return cls, pod


_NPU_CACHE = {"t": 0.0, "v": None}


def _k8s_get(path):
    """K8s API GET(SA 토큰). 클러스터 밖이거나 실패하면 예외 — 호출자가 처리함."""
    import ssl
    import urllib.request
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    host = os.environ.get("KUBERNETES_SERVICE_HOST", "")
    if not host:
        raise RuntimeError("클러스터 밖")
    tok = open(os.path.join(sa, "token")).read().strip()
    ctx = ssl.create_default_context(cafile=os.path.join(sa, "ca.crt"))
    req = urllib.request.Request(
        "https://%s:%s%s" % (host, os.environ.get("KUBERNETES_SERVICE_PORT", "443"), path),
        headers={"Authorization": "Bearer " + tok})
    with urllib.request.urlopen(req, timeout=3, context=ctx) as r:
        return json.load(r)


def _npu_available():
    """NPU 가용 코어 — 노드 allocatable(플러그인의 동적 광고와 같은 소스) 기준.
    조회 실패 시 None. 10 s 캐시(/capacity 폴링 부하 방지).

    가용 = allocatable − 이 노드의 파드가 요청한 PE.
      할당된 PE 는 Healthy 로 유지되어 allocatable 에서 빠지지 않으므로 요청량을 따로 뺌."""
    now = time.time()
    if now - _NPU_CACHE["t"] < 10:
        return _NPU_CACHE["v"]
    v, res = None, "keti.re.kr/npu-pe"
    try:
        al = _k8s_get("/api/v1/nodes/%s" % _node_name()).get("status", {}).get("allocatable", {})
        if res in al:
            # resourceVersion=0: API 서버의 캐시에서 응답함(주기 조회의 부하 감소)
            pods = _k8s_get("/api/v1/pods?resourceVersion=0&fieldSelector=spec.nodeName%3D" + _node_name())
            used = sum(int(((c.get("resources") or {}).get("limits") or {}).get(res, 0))
                       for q in pods.get("items", [])
                       if q.get("status", {}).get("phase") not in ("Succeeded", "Failed")
                       for c in q["spec"].get("containers", []))
            v = max(0, int(al[res]) - used)
    except Exception:
        v = None
    _NPU_CACHE["t"], _NPU_CACHE["v"] = now, v
    return v


def _remote_pools():
    """RemotePool CR 목록 — ServiceAccount 토큰으로 API 직접 조회 (RBAC 필요).

    실패 · 부재 시 None — 호출자는 kraken_remote_* 를 내보내지 않음."""
    import ssl
    import urllib.request
    sa = "/var/run/secrets/kubernetes.io/serviceaccount"
    host = os.environ.get("KUBERNETES_SERVICE_HOST", "")
    if not host:
        return None
    try:
        tok = open(os.path.join(sa, "token")).read().strip()
        ctx = ssl.create_default_context(cafile=os.path.join(sa, "ca.crt"))
        url = "https://%s:%s/apis/keti.re.kr/v1alpha1/remotepools" % (
            host, os.environ.get("KUBERNETES_SERVICE_PORT", "443"))
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok})
        with urllib.request.urlopen(req, timeout=3, context=ctx) as r:
            return json.load(r).get("items", [])
    except Exception as e:
        global _REMOTE_WARNED
        if not _REMOTE_WARNED:
            _REMOTE_WARNED = True
            print(f"[controller][경고] RemotePool 조회 실패 err={e!r} — "
                  f"kraken_remote_* 계열은 내보내지 않는다(0 아님, 부재). "
                  f"RBAC(remotepools get/list)·CRD 존재를 확인하라.", flush=True)
        return None


AGENT_LATEST = os.environ.get("KRAKEN_AGENT_LATEST", "/var/lib/kraken/advisor_latest.json")
AGENT_POLL_S = float(os.environ.get("KRAKEN_AGENT_POLL_S", "15"))


def _agent_advice():
    """(본문, HTTP 상태). 권고가 없거나 유효 시간이 지났으면 그 사실을 응답함 —
    Agent 가 종료된 뒤 이전 권고가 계속 제공되는 것을 방지함. 유효 시간 = 판정 주기 × 3."""
    try:
        rec = json.load(open(AGENT_LATEST))
    except FileNotFoundError:
        return {"ok": False, "error": "권고 없음 — Agent 가 아직 한 번도 판정하지 않았다",
                "path": AGENT_LATEST}, 404
    except Exception as e:
        return {"ok": False, "error": "권고 파일 읽기 실패: %r" % (e,)}, 500
    age = round(time.time() - float(rec.get("ts", 0)), 1)
    stale = age > AGENT_POLL_S * 3
    out = {"ok": not stale and not rec.get("halted"), "age_s": age, "stale": stale,
           "advice": rec}
    return out, (503 if stale else 200)


def _metrics_response():
    cap = _capacity_response()
    d = cap["devices"][0]
    c = d["capacity"]
    node = _prom_escape(cap["node"])
    L = 'node="%s",device="%s",location="local"' % (node, _prom_escape(d["uuid"]))
    ratio = c["allocation_ratio"]
    hint = d["interference_hint"]
    # zone 판정 — 임계는 /capacity interference_hint 와 같은 상수
    #   (<1.00 무간섭 / 1.00~1.40 전이 / >=1.40 간섭)
    zone = 2 if ratio >= hint["interference_above"] else (
        1 if ratio >= hint["no_interference_below"] else 0)

    out = []

    def fam(name, help_, series):
        if not series:
            return                      # 계열이 비면 HELP/TYPE 도 생략
        out.append("# HELP %s %s" % (name, help_))
        out.append("# TYPE %s gauge" % name)
        out.extend(series)

    fam("kraken_node_physical_lsu", "물리 논리 용량(실측 LSU)",
        ["kraken_node_physical_lsu{%s} %s" % (L, c["physical_lsu"])])
    adv_series = ["kraken_node_advertised_lsu{%s} %s" % (L, c["advertised_lsu"])]
    fam("kraken_node_overcommit_factor", "오버커밋 배율(catalog overcommit_factor)",
        ["kraken_node_overcommit_factor{%s} %s" % (L, c["overcommit_factor"])])
    fam("kraken_node_allocation_ratio", "총 할당률(=Σpct, 간섭 축)",
        ["kraken_node_allocation_ratio{%s} %s" % (L, ratio)])
    fam("kraken_node_interference_zone",
        "0=무간섭(<100%) 1=전이 2=간섭(>=140%) — 임계는 interference_hint 동일",
        ["kraken_node_interference_zone{%s} %s" % (L, zone)])
    fam("kraken_node_npu_cores_available", "NPU 가용 코어(/capacity npu 와 동일 소스)",
        ['kraken_node_npu_cores_available{node="%s"} %s'
         % (node, cap["npu"]["available_cores"])])

    pct_s, mem_s, tr_s, ctr_s, armed_s, mode_s = [], [], [], [], [], []
    for s in d.get("slices", []):
        cls, pod = _slice_extra(s["tenant"])
        SL = L + ',tenant="%s"' % _prom_escape(s["tenant"])
        if pod:
            SL += ',pod="%s"' % _prom_escape(pod)
        if cls:
            SL += ',class="%s"' % cls
        pct_s.append("kraken_slice_compute_pct{%s} %s" % (SL, s["compute_pct"]))
        mem_s.append("kraken_slice_mem_mb{%s} %s" % (SL, s["mem_mb"]))
        tr_s.append("kraken_slice_time_ratio{%s} %s" % (SL, s["time_ratio"]))
        # 계약값 — time_ratio(적용값)의 의미는 유지하고 별도 계열로 분리함
        if "contract_time_ratio" in s:
            ctr_s.append("kraken_slice_contract_time_ratio{%s} %s"
                         % (SL, s["contract_time_ratio"]))
        armed_s.append("kraken_slice_armed{%s} %s" % (SL, 1 if s["armed"] else 0))
        # mode 값 = feeder 의 슬라이스 상태(armed / released)
        mode_s.append('kraken_slice_control_mode{%s,mode="%s"} 1'
                      % (SL, "armed" if s["armed"] else "released"))
    fam("kraken_slice_compute_pct", "슬라이스 연산 몫(%)", pct_s)
    fam("kraken_slice_mem_mb", "슬라이스 메모리 쿼터(MB, sliceSpec 동일 산식)", mem_s)
    fam("kraken_slice_time_ratio", "슬라이스 시간 몫 — 현재 적용값", tr_s)
    fam("kraken_slice_contract_time_ratio",
        "슬라이스 시간 몫 — 계약값(등록 시점)", ctr_s)
    fam("kraken_slice_armed", "1=제어 걸림(armed) 0=풀림(released)", armed_s)
    fam("kraken_slice_control_mode", "슬라이스 제어 상태(mode=armed|released)", mode_s)

    # 유지율 — loop_api RETENTION 저장소 (간섭 제어가 보고한 값만)
    #   신호 없는 슬라이스는 계열을 생략함 (0 채움 안 함). 10초 넘게 갱신되지 않은 값은 제외함
    ret_s = []
    try:
        import loop_api as _la
        for t, v in list(getattr(_la, "RETENTION", {}).items()):
            if v.get("retention") is None or time.time() - v.get("ts", 0) > 10:
                continue
            cls, pod = _slice_extra(t)
            RSL = L + ',tenant="%s"' % _prom_escape(t)
            if pod:
                RSL += ',pod="%s"' % _prom_escape(pod)
            ret_s.append("kraken_slice_retention_ratio{%s} %s"
                         % (RSL, v["retention"]))
    except Exception:
        pass
    fam("kraken_slice_retention_ratio",
        "victim 유지율(base_p95/현재_p95, ④ closed_loop 보고 — 신호 있는 것만)", ret_s)

    pools = _remote_pools()
    leased_s, phase_s = [], []
    if pools:
        for p in pools:
            dev = p.get("spec", {}).get("device", {})
            st = p.get("status", {})
            RL = ('node="%s",device="%s",location="remote",provider="%s"'
                  % (node, _prom_escape(dev.get("uuid", "")),
                     _prom_escape(p.get("spec", {}).get("providerHost", ""))))
            adv_series.append("kraken_node_advertised_lsu{%s} %s"
                              % (RL, st.get("advertisedLsu", 0)))
            leased_s.append("kraken_remote_leased_lsu{%s} %s"
                            % (RL, st.get("leasedLsu", 0)))
            if st.get("phase"):
                phase_s.append('kraken_remote_pool_phase{%s,phase="%s"} 1'
                               % (RL, _prom_escape(st["phase"])))
    fam("kraken_node_advertised_lsu", "스케줄링에 노출한 LSU(local/remote)", adv_series)
    fam("kraken_remote_leased_lsu", "원격 풀 lease 중 LSU", leased_s)
    fam("kraken_remote_pool_phase", "RemotePool phase(라벨 phase, 값 1)", phase_s)

    return "\n".join(out) + "\n"


# ── 백그라운드 루프 ───────────────────────────────────────────────────────────
def _idle_check_loop(stop_event: threading.Event):
    while not stop_event.is_set():
        try:
            _overcommit.tick_idle_check()
        except Exception:
            pass
        stop_event.wait(1.0)   # 1초 간격


# ── 진입점 ────────────────────────────────────────────────────────────────────
def main():
    global _shm, _mm, _registry, _allocator, _overcommit, _scheduler, _group_id

    parser = argparse.ArgumentParser(prog="kraken_controller")
    parser.add_argument("--group",      default="default",  help="그룹 ID")
    parser.add_argument("--port",       type=int, default=8090)
    parser.add_argument("--sm",         type=int, default=0,
                        help="물리 SM 수 (0=자동 감지)")
    parser.add_argument("--mem",        type=int, default=0,
                        help="물리 메모리(MB) (0=자동 감지)")
    parser.add_argument("--no-mps",     action="store_true",
                        help="MPS 데몬 자동 시작 억제")
    args = parser.parse_args()

    _group_id = args.group

    # GPU 정보 감지
    detected_sm, detected_mem = get_gpu_info()
    physical_sm  = args.sm  or detected_sm  or 80
    physical_mem = args.mem or detected_mem or 16384

    print(f"[controller] 시작: group={_group_id} GPU SM={physical_sm} mem={physical_mem}MB")

    # SHM 생성
    _shm, _mm = create_shm(_group_id, physical_sm, physical_mem)
    print(f"[controller] SHM 생성: /dev/shm/kraken_{_group_id} "
          f"({import_size()} bytes)")

    # 모듈 초기화
    _registry   = Registry(_shm)
    _allocator  = Allocator(_shm)
    _overcommit = OvercommitManager(_shm)
    _scheduler  = Scheduler(_shm)

    # MPS 시작
    if not args.no_mps:
        _allocator.setup_mps()

    # 폐루프 모듈 초기화 (상주 피더 스레드 포함)
    loop_api.init()

    # 백그라운드 idle 감지
    stop_event = threading.Event()
    idle_thread = threading.Thread(target=_idle_check_loop,
                                   args=(stop_event,), daemon=True)
    idle_thread.start()

    # 종료 처리
    def shutdown(sig, frame):
        print("\n[controller] 종료 중...")
        stop_event.set()
        loop_api.stop()
        if not args.no_mps:
            _allocator.stop_mps()
        sys.exit(0)

    signal.signal(signal.SIGINT,  shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # HTTP 서버
    server = HTTPServer(("0.0.0.0", args.port), Handler)
    print(f"[controller] HTTP API: http://0.0.0.0:{args.port}")
    print(f"[controller] 준비 완료. Ctrl+C로 종료.")
    server.serve_forever()


def import_size():
    import ctypes
    from kraken_shm import KrakenSharedState
    return ctypes.sizeof(KrakenSharedState)


if __name__ == "__main__":
    main()
