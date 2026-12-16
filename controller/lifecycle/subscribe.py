"""phase_online 이벤트 구독 배선.

phase_online/detector_proc 가 기록하는 events JSONL 을 tail-follow 하고,
transition 이벤트마다 등록된 핸들러를 호출함.
  - 자동 정책 판단 기능은 없음 — 어떤 조치를 할지는 핸들러(수동 등록)가 정함
  - 기본 제공 핸들러는 adaptive_map 의 phase_transition_actions 규칙을 따르는 데까지만 수행함
  - 파일 폴링 주기 50ms
"""
import json
import os
import threading
import time

POLL_S = 0.05   # 파일 폴링 주기


class EventSubscriber:
    def __init__(self, events_path, handler, audit=None, match=None):
        """handler(event_dict) — match 를 통과한 이벤트마다 호출.

        match(event)->bool: 기본 None = transition 이벤트만 (기존 동작).
        TERM_PREDICTED 등 다른 스키마를 구독할 때 사용 (기본값 경로는 동일).
        """
        self.events_path = events_path
        self.handler = handler
        self.audit = audit if audit is not None else []
        self.match = match if match is not None else (
            lambda e: bool(e.get("transition")))
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2.0)

    def _run(self):
        pos = 0
        while not self._stop.is_set():
            try:
                lines = open(self.events_path).readlines()
            except OSError:
                time.sleep(POLL_S)
                continue
            for line in lines[pos:]:
                pos += 1
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if self.match(e):
                    self.audit.append({"t": round(time.time(), 3),
                                       "kind": "event_seen",
                                       "event": e})
                    try:
                        self.handler(e)
                    except Exception as ex:      # 핸들러 오류는 구독을 죽이지 않음
                        self.audit.append({"t": round(time.time(), 3),
                                           "kind": "handler_error",
                                           "error": repr(ex)})
            time.sleep(POLL_S)
