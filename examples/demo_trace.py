"""Collect bounded, session-scoped observations for the localhost demo."""

from collections import deque
from contextlib import contextmanager
import json
import os
from pathlib import Path
from threading import Lock
from time import monotonic, time


class DemoTrace:
    def __init__(self, member, file=None):
        self.member = str(member)
        self.file = Path(file) if file else None
        self.events = deque(maxlen=250)
        self.lock = Lock()
        self.secret = os.getenv("ACTIONBASE_DEMO_API_KEY")

    def record(self, component, action, **detail):
        event_id = detail.pop("eventId", None)
        preview = json.dumps(detail, ensure_ascii=False, default=lambda _: "[unsupported value]")
        if self.secret:
            preview = preview.replace(json.dumps(self.secret, ensure_ascii=False)[1:-1], "[redacted]")
        detail = json.loads(preview) if len(preview) <= 16_000 else {"preview": preview[:16_000], "truncated": True}
        event = {
            "at": int(time() * 1000), "component": component, "action": action,
            "memberId": self.member, "detail": detail,
        }
        if event_id:
            event["eventId"] = event_id
        with self.lock:
            self.events.append(event)

    @contextmanager
    def step(self, component, action, **detail):
        started = monotonic()
        self.record(component, f"{action} started", **detail)
        result = {}
        try:
            yield result
        except Exception as error:
            failure = {"error": type(error).__name__}
            status = getattr(error, "code", getattr(error, "status", None))
            if isinstance(status, int):
                failure["status"] = status
            self.record(component, f"{action} failed", **detail, **failure,
                        durationMs=round((monotonic() - started) * 1000))
            raise
        else:
            self.record(component, f"{action} completed", **detail, **result,
                        durationMs=round((monotonic() - started) * 1000))

    def snapshot(self):
        with self.lock:
            events = list(self.events)
        if self.file:
            try:
                with self.file.open("rb") as stream:
                    stream.seek(0, 2)
                    size = stream.tell()
                    stream.seek(max(0, size - 512 * 1024))
                    if size > 512 * 1024:
                        stream.readline()
                    lines = stream.read(512 * 1024).splitlines()
                for line in lines:
                    try:
                        event = json.loads(line)
                    except (UnicodeError, ValueError):
                        continue
                    if (isinstance(event, dict) and event.get("memberId") == self.member
                            and isinstance(event.get("at"), int)):
                        events.append(event)
            except OSError:
                pass
        return sorted(events, key=lambda event: event["at"])[-250:]
