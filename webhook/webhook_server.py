#!/usr/bin/env python3
# 파드 입장(admission) 웹훅 — 상시 구성 요소, 파드로 상주함
#   - annotation(kraken.keti.re.kr/workload-class 등) → 컨테이너 env(KRAKEN_WORKLOAD_CLASS) 변환 (A-3 규격)
#   - 외부 스케줄링 계층은 annotation 만 지정하고, env 주입은 이 웹훅이 담당함
#   - 안전: 지정되지 않은 annotation 은 아무것도 주입하지 않음 (기본값을 만들어 넣지 않음)
import base64, json, os, ssl, time
from http.server import BaseHTTPRequestHandler, HTTPServer

CERT = os.environ.get("KRAKEN_WH_CERT", "/etc/kraken-webhook/tls.crt")
KEY = os.environ.get("KRAKEN_WH_KEY", "/etc/kraken-webhook/tls.key")
ANN = "kraken.keti.re.kr/"
# env 충돌 방지 — 파드가 자체 LD_PRELOAD / PYTHONPATH 를 지정하면 device plugin Allocate 의 주입이
#   파드 spec 에 의해 덮어써져, libbless 가 적재되지 않고 시간 몫 제어 · 메모리 쿼터 · class 선언이 사라짐
#   Allocate 는 파드 env 를 읽을 수 없지만 웹훅은 읽을 수 있으므로 여기서 결합함
#   순서: 플랫폼 값을 앞에 둠 — 다른 라이브러리가 libcudart 를 직접 잡아도 앞에 있으면 후킹이 유지됨
LSU_RES = "keti.re.kr/lsu"
PREPEND = {
    "LD_PRELOAD": os.environ.get("KRAKEN_WH_PRELOAD",
                                 "/var/lib/kraken/lib/libbless.so"),
    # sitecustomize 는 BLESS_FAST_TEARDOWN=1 일 때만 동작하므로, 빠른 해지가 꺼져 있어도
    #   이 경로를 앞에 붙이는 것은 무해함
    "PYTHONPATH": os.environ.get("KRAKEN_WH_PYPATH", "/var/lib/kraken/py"),
}


def wants_lsu(c):
    """LSU 를 요청하는 컨테이너만 대상."""
    lim = ((c.get("resources") or {}).get("limits") or {})
    req = ((c.get("resources") or {}).get("requests") or {})
    return LSU_RES in lim or LSU_RES in req


def env_patches(c, i):
    """이미 설정된 LD_PRELOAD / PYTHONPATH 앞에 플랫폼 값을 결합함.

    · 파드가 해당 변수를 쓰지 않으면 변경하지 않음 — Allocate 가 주입함
      (웹훅이 설정하면 Allocate 의 기능 조합(tracer · 빠른 해지)을 덮어쓰게 됨)
    · 이미 플랫폼 값이 들어 있으면 중복 추가하지 않음 (재적용 안전)
    · valueFrom 으로 지정된 값은 문자열이 아니므로 변경하지 않음 (제어 적용 여부 탐지로 확인)
    """
    out = []
    for j, e in enumerate(c.get("env") or []):
        name = e.get("name")
        if name not in PREPEND or "value" not in e:
            continue
        ours = PREPEND[name]
        cur = e.get("value") or ""
        if not cur or ours in cur.split(":"):
            continue
        out.append({"op": "replace",
                    "path": f"/spec/containers/{i}/env/{j}/value",
                    "value": f"{ours}:{cur}"})
    return out
# A-3 pipeline-stage → workload-class 매핑 (class 를 명시하지 않은 경우만)
STAGE_MAP = {"prefill": "compute", "decode": "memory"}


def resolve_class(ann):
    """A-3 규격. class 명시 우선, 없으면 stage 매핑, 둘 다 없으면 None(주입 안 함)."""
    c = ann.get(ANN + "workload-class")
    if c in ("compute", "memory"):
        return c
    stage = ann.get(ANN + "pipeline-stage")
    return STAGE_MAP.get(stage)


def build_patch(pod):
    ann = (pod.get("metadata") or {}).get("annotations") or {}
    patches = []
    # env 충돌 방지 — annotation 유무와 무관하게 먼저 처리함
    #   (A-3 annotation → env 변환은 선택 기능이지만 이 처리는 제어 적용의 전제 조건임)
    for i, c in enumerate(pod.get("spec", {}).get("containers", [])):
        if wants_lsu(c):
            patches.extend(env_patches(c, i))
    wclass = resolve_class(ann)
    if wclass is None:
        return patches                 # 미지정 → class 주입 안 함 (안전 기본값)
    prio = ann.get(ANN + "priority")
    for i, c in enumerate(pod["spec"]["containers"]):
        envs = c.get("env")
        base = f"/spec/containers/{i}/env"
        # KRAKEN_WORKLOAD_CLASS env 가 이미 있으면 건너뜀 (외부 스케줄링 계층이 직접 설정한 경우 유지)
        if any(e.get("name") == "KRAKEN_WORKLOAD_CLASS" for e in (envs or [])):
            continue
        if envs is None:
            patches.append({"op": "add", "path": base, "value": []})
        patches.append({"op": "add", "path": base + "/-",
                        "value": {"name": "KRAKEN_WORKLOAD_CLASS", "value": wclass}})
        if prio:
            patches.append({"op": "add", "path": base + "/-",
                            "value": {"name": "KRAKEN_PRIORITY", "value": prio}})
    return patches


# 상태 확인 — 실제 심사 · 패치 횟수와 기동 시각을 /healthz 로 노출함 (재시작 여부도 확인 가능)
_STAT = {"started": time.time(), "reviews": 0, "patched": 0, "errors": 0}


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.split("?")[0].rstrip("/") not in ("/healthz", "/health"):
            self.send_response(404); self.end_headers(); return
        body = json.dumps({"ok": True, "uptime_s": round(time.time() - _STAT["started"], 1),
                           **{k: v for k, v in _STAT.items() if k != "started"}}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if os.environ.get("KRAKEN_WH_REQLOG"):
            with open(os.environ["KRAKEN_WH_REQLOG"], "a") as lf:
                lf.write(f"POST path={self.path}\n")
        if self.path.split("?")[0].rstrip("/") != "/mutate":
            self.send_response(404); self.end_headers(); return
        n = int(self.headers.get("Content-Length", 0))
        review = json.loads(self.rfile.read(n) or b"{}")
        req = review.get("request", {})
        uid = req.get("uid", "")
        if os.environ.get("KRAKEN_WH_REQLOG"):
            with open(os.environ["KRAKEN_WH_REQLOG"], "a") as lf:
                obj = req.get("object", {})
                lf.write(f"REQ uid={uid} ns={req.get('namespace')} name={(obj.get('metadata') or {}).get('name')} ann={(obj.get('metadata') or {}).get('annotations')}\n")
        resp = {"uid": uid, "allowed": True}
        _STAT["reviews"] += 1
        try:
            patches = build_patch(req.get("object", {}))
            if patches:
                resp["patchType"] = "JSONPatch"
                resp["patch"] = base64.b64encode(json.dumps(patches).encode()).decode()
                _STAT["patched"] += 1
        except Exception:
            _STAT["errors"] += 1
            pass                        # 오류 시 allowed=True, 패치 없음 (파드 생성을 막지 않음)
        out = json.dumps({"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview",
                          "response": resp}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out))); self.end_headers(); self.wfile.write(out)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("KRAKEN_WH_PORT", "8443"))
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(CERT, KEY)
    srv = HTTPServer(("0.0.0.0", port), H)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    print(f"[kraken-webhook] build={os.environ.get('KRAKEN_BUILD_STAMP', 'unstamped')}", flush=True)
    print(f"[kraken-webhook] https://0.0.0.0:{port}/mutate  ·  /healthz", flush=True)
    srv.serve_forever()
