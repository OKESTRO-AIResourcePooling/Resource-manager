"""libbless stderr 신호 수집 — K8s 로그 API 경유.

목적: libbless 는 통계를 두 곳에 출력함
    feed.log  → total/kernels, gate_*, qmd_*      (컨트롤러가 읽을 수 있음)
    stderr    → mem/ctx/queue/syscall/sm + time_stats 의 avg_kernel · time_credit
  stderr 은 워크로드 컨테이너 내부에 있으나, 컨테이너 런타임이 수집하므로 K8s 로그 API 로 읽을 수 있음
  (libbless 를 수정하지 않고 확보)

경로:
  ① 소켓으로 통계 명령 전송 (mem_stats / ctx_stats / ... — libbless 가 stderr 에 1줄 출력)
  ② watcher 가 미리 기록한 <sockDir>/<devID>/podref 로 파드 조회
  ③ GET /api/v1/namespaces/<ns>/pods/<name>/log?container=..&tailLines=N 파싱

한계:
  - 주기 관측용이며 고빈도 계측용이 아님 (호출마다 API 왕복 + 로그 tail)
  - 로그 회전(kubelet containerLogMaxSize) 시 오래된 줄이 사라짐 (출력 직후 읽으므로 보통 문제없음)
  - 파드별 스트림이므로 비용이 테넌트 수에 비례함
"""
import json
import os
import re
import socket
import ssl
import time
import urllib.request

SA = "/var/run/secrets/kubernetes.io/serviceaccount"
# 출력 → 로그 반영 대기 시간 (컨테이너 런타임이 stderr 을 파일로 넘기는 시간)
#   feeder 의 occupancy 정착 대기(0.1s)와 같은 수준으로 설정함
SETTLE_S = float(os.environ.get("KRAKEN_STDERR_SETTLE_S", "0.3"))
TAIL_LINES = int(os.environ.get("KRAKEN_STDERR_TAIL", "40"))

_WARNED = set()


def _warn(key, msg):
    """경고 출력 — 같은 사유는 1회만."""
    if key not in _WARNED:
        _WARNED.add(key)
        print(f"[scanner][경고] {msg}", flush=True)


# libbless stderr 한 줄 → (kind, {k: v})
#   형식은 libbless 의 fprintf 출력 그대로. 값은 모두 `k=v` 공백 구분
_LINE = re.compile(r"^\[libbless\]\s+(\w+):\s+(.*)$")
# time_stats 는 형식이 다름 — `kind:` 접두 없이 k=v 가 바로 옴
#   ("[libbless] mode=1 time_credit=... avg_kernel=..."). 파서에서 처리함
_BARE = re.compile(r"^\[libbless\]\s+(mode=.*)$")
_KV = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=(-?[\d.]+|\S+)")


def parse_libbless_line(line):
    """`[libbless] mem: alloc_count=3 ... quota_MB=0.00` → ("mem", {...}).

    숫자는 int/float, 나머지는 문자열. 해석 실패는 None (경고는 호출자가 담당)."""
    t = line.strip()
    m = _LINE.match(t)
    if m:
        kind, rest = m.group(1), m.group(2)
    else:
        b = _BARE.match(t)
        if not b:
            return None
        kind, rest = "time", b.group(1)
    out = {}
    for k, v in _KV.findall(rest):
        try:
            out[k] = int(v)
        except ValueError:
            try:
                out[k] = float(v)
            except ValueError:
                out[k] = v
    return (kind, out) if out else None


def read_podref(sock_dir, dev_id):
    """watcher 기록 → (ns, name, container). 없으면 None."""
    try:
        with open(os.path.join(sock_dir, dev_id, "podref")) as f:
            parts = f.read().strip().split("/")
    except OSError:
        return None
    return tuple(parts) if len(parts) == 3 else None


class StderrSignals:
    """소켓 명령 전송 + 파드 로그 파싱. 기본 꺼짐."""

    # libbless 가 stderr 에만 출력하는 통계 명령 목록
    STDERR_ONLY = ("mem_stats", "ctx_stats", "queue_stats", "sm_stats")
    # time_stats 는 feed.log 에도 출력되지만 avg_kernel · time_credit 은 stderr 줄에만 있음
    BOTH = ("time_stats",)

    def __init__(self, sock_dir, send_fn, api=None, token=None, sleep_fn=time.sleep):
        self.sock_dir = sock_dir
        self._send = send_fn
        self._sleep = sleep_fn
        self.api = api or ("https://" + os.environ.get("KUBERNETES_SERVICE_HOST", "")
                           + ":" + os.environ.get("KUBERNETES_SERVICE_PORT", "443"))
        self.token = token
        if self.token is None:
            try:
                self.token = open(os.path.join(SA, "token")).read().strip()
            except OSError:
                self.token = ""
        self._ctx = ssl.create_default_context(cafile=os.path.join(SA, "ca.crt")) \
            if os.path.exists(os.path.join(SA, "ca.crt")) else None

    # ---- K8s 로그 ----
    def pod_log(self, ns, name, container, tail=TAIL_LINES):
        if not self.token:
            _warn("no_token", "ServiceAccount 토큰을 읽지 못했다 — "
                              "stderr 신호 수집이 비활성된다")
            return None
        url = (f"{self.api}/api/v1/namespaces/{ns}/pods/{name}/log"
               f"?container={container}&tailLines={tail}")
        req = urllib.request.Request(url, headers={
            "Authorization": "Bearer " + self.token})
        try:
            with urllib.request.urlopen(req, timeout=5, context=self._ctx) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:
            _warn(f"log_{ns}/{name}",
                  f"파드 로그 조회 실패 {ns}/{name}: {e} — "
                  f"RBAC(pods/log get) 또는 파드 상태를 확인할 것")
            return None

    # ---- 수집 ----
    def collect(self, dev_id, sock_path, kinds=None):
        """한 테넌트의 stderr 신호를 한 번 수집. 실패는 None + 경고."""
        ref = read_podref(self.sock_dir, dev_id)
        if ref is None:
            _warn(f"podref_{dev_id}",
                  f"{dev_id}: podref 선기록이 없다 — watcher 가 아직 안 썼거나 "
                  f"우리 리소스를 요청하지 않은 파드다. 이 테넌트는 건너뛴다")
            return None
        ns, name, container = ref
        cmds = list(kinds) if kinds else list(self.STDERR_ONLY) + list(self.BOTH)
        for c in cmds:
            self._send(sock_path, c)
        self._sleep(SETTLE_S)
        txt = self.pod_log(ns, name, container)
        if txt is None:
            return None
        out = {}
        for line in txt.splitlines():
            p = parse_libbless_line(line)
            if p:
                out[p[0]] = p[1]          # 같은 종류는 마지막 줄이 최신
        if not out:
            _warn(f"parse_{dev_id}",
                  f"{dev_id}: 파드 로그 {len(txt.splitlines())}줄에서 libbless 통계 "
                  f"줄을 찾지 못했다 — 발화 지연/로그 회전/형식 변경 중 하나다")
            return None
        out["_pod"] = f"{ns}/{name}/{container}"
        return out

    # ---- EMA vs 누적 평균 ----
    @staticmethod
    def kernel_size_signal(stderr_stats, feed_total_us, feed_kernels):
        """커널 크기 분포의 대용 신호.

        avg_kernel(EMA, stderr) 과 total/kernels(누적 평균, feed.log)의 비
          > 1  최근 커널이 전체 평균보다 큼
          < 1  최근 커널이 더 작음
        완전한 분포가 아니라 '최근 대비 전체'의 변화만 나타냄 (libbless 는 분포 정보를 제공하지 않음).
        """
        st = stderr_stats or {}
        ema = st.get("time", {}).get("avg_kernel") if "time" in st \
            else st.get("avg_kernel")
        if ema is None or not feed_kernels:
            return None
        cum = feed_total_us / feed_kernels
        if cum <= 0:
            return None
        return {"avg_kernel_ema_us": ema, "avg_kernel_cum_us": round(cum, 2),
                "ratio_ema_over_cum": round(ema / cum, 4)}
