#!/usr/bin/env python3
"""모드 전환 이벤트 발행 — 파드 내부에서 K8s API 직접 호출.

  - 모드 전환은 device-plugin 파드 안에서 일어나고 그 컨테이너에는 kubectl 이 없으므로,
    ServiceAccount 로 API 를 직접 호출함 (stderr_signals.py 와 같은 방식)
  - 발행 실패는 제어를 막지 않으며, 호출자가 경고를 남기도록 예외를 전달함
"""
import json
import os
import ssl
import urllib.error
import urllib.request

SA = "/var/run/secrets/kubernetes.io/serviceaccount"
NODE = os.environ.get("KRAKEN_NODE_NAME", "")


def _api_base():
    h = os.environ.get("KUBERNETES_SERVICE_HOST", "")
    p = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    return "https://%s:%s" % (h, p) if h else ""


def _token():
    try:
        return open(os.path.join(SA, "token")).read().strip()
    except Exception:
        return ""


def _ctx():
    ca = os.path.join(SA, "ca.crt")
    return ssl.create_default_context(cafile=ca) if os.path.exists(ca) else None


def emit(reason, message, tenant="", warn=False, namespace="kube-system",
         pod="", pod_ns="", event_name="", component="kraken-bless-feeder"):
    """K8s Event 발행. 성공 True, 중복(409) "dup", 실패 시 예외.

    기본 인자로 호출하면 Node 대상 · generateName 방식으로 동작함. 선택 인자:
      pod/pod_ns   — 지정 시 involvedObject 를 해당 Pod 로, Event 도 그 네임스페이스에 생성함
                     (kubectl describe pod 에 표시되려면 같은 네임스페이스여야 함)
      event_name   — 지정 시 generateName 대신 고정 이름 사용. 재발행은 API 가 409(AlreadyExists)로
                     걸러내므로 중복 발행이 멱등해짐 (파드 재시작 · watcher 재조정 · 플러그인 재기동 경로)
    """
    base = _api_base()
    tok = _token()
    if not base or not tok:
        raise RuntimeError("클러스터 내부가 아니거나 서비스 어카운트 없음 "
                           "(api=%r token=%s)" % (base, bool(tok)))
    if pod:
        involved = {"kind": "Pod", "name": pod,
                    "namespace": pod_ns or namespace}
        namespace = pod_ns or namespace
    else:
        node = NODE or os.environ.get("NODE_NAME", "")
        if not node:
            raise RuntimeError("KRAKEN_NODE_NAME 미설정 — involvedObject 를 만들 수 없다")
        involved = {"kind": "Node", "name": node}
        # 클러스터 범위 객체(Node)의 Event 는 "default" 네임스페이스에 생성해야 함
        #   (다른 네임스페이스에 만들면 involvedObject.namespace("")와 불일치해 422 오류)
        namespace = "default"
    meta = {"namespace": namespace}
    if event_name:
        meta["name"] = event_name
    else:
        meta["generateName"] = "kraken-mode-"
    ev = {
        "apiVersion": "v1", "kind": "Event",
        "metadata": meta,
        "involvedObject": involved,
        "reason": reason, "message": message,
        "type": "Warning" if warn else "Normal",
        "source": {"component": component},
    }
    req = urllib.request.Request(
        "%s/api/v1/namespaces/%s/events" % (base, namespace),
        data=json.dumps(ev).encode(), method="POST",
        headers={"Authorization": "Bearer " + tok,
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5, context=_ctx()) as r:
            if r.status not in (200, 201):
                raise RuntimeError("HTTP %s" % r.status)
    except urllib.error.HTTPError as e:
        if e.code == 409 and event_name:
            return "dup"    # 고정 이름 재발행 — 이미 발행됨 (정상 경로)
        raise
    return True
