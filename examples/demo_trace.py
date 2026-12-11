"""Collect bounded, session-scoped observations for the localhost demo."""

from collections import deque
from contextlib import contextmanager
import json
import os
from pathlib import Path
from threading import Lock
from time import monotonic, time


MAX_TURNS = 100
MAX_EVENTS_PER_TURN = 64
MAX_READ_BYTES = 4 * 1024 * 1024


def turn_number(value):
    return value if type(value) is int and value > 0 else None


class DemoTrace:
    def __init__(self, member, file=None):
        self.member = str(member)
        self.file = Path(file) if file else None
        self.session = deque(maxlen=MAX_EVENTS_PER_TURN)
        self.turns = {}
        self.expired_through = 0
        self.file_identity = None
        self.file_offset = 0
        self.lock = Lock()
        self.secret = os.getenv("ACTIONBASE_DEMO_API_KEY")

    def record(self, component, action, **detail):
        event_id = detail.pop("eventId", None)
        turn = turn_number(detail.pop("turnNumber", None))
        preview = json.dumps(detail, ensure_ascii=False, default=lambda _: "[unsupported value]")
        if self.secret:
            preview = preview.replace(json.dumps(self.secret, ensure_ascii=False)[1:-1], "[redacted]")
        safe_detail = json.loads(preview)
        if len(preview) > 16_000:
            trace_keys = {"requestId", "callId", "name", "model", "status", "mode", "durationMs"}
            safe_detail = {key: safe_detail[key] for key in trace_keys & safe_detail.keys()}
            safe_detail.update(preview=preview[:16_000], truncated=True)
        event = {
            "at": int(time() * 1000), "component": component, "action": action,
            "memberId": self.member, "detail": safe_detail,
        }
        if event_id:
            event["eventId"] = event_id
        if turn is not None:
            event["turnNumber"] = turn
        with self.lock:
            self._store(event)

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
            self.record(component, f"{action} failed",
                        **(detail | failure | {"durationMs": round((monotonic() - started) * 1000)}))
            raise
        else:
            self.record(component, f"{action} completed",
                        **(detail | result | {"durationMs": round((monotonic() - started) * 1000)}))

    def _store(self, event):
        turn = event.get("turnNumber")
        if turn is None:
            records = self.session
        else:
            if turn <= self.expired_through:
                return
            if turn not in self.turns and len(self.turns) == MAX_TURNS:
                oldest = min(self.turns)
                if turn < oldest:
                    return
                del self.turns[oldest]
                self.expired_through = oldest
            records = self.turns.setdefault(turn, deque(maxlen=MAX_EVENTS_PER_TURN))
        if event not in records:
            records.append(event)

    def _read_file(self):
        if self.file is None:
            return
        try:
            with self.file.open("rb") as stream:
                stat = os.fstat(stream.fileno())
                identity = (stat.st_dev, stat.st_ino)
                if self.file_identity != identity or stat.st_size < self.file_offset:
                    self.file_identity = identity
                    self.file_offset = 0
                if stat.st_size - self.file_offset > MAX_READ_BYTES:
                    stream.seek(stat.st_size - MAX_READ_BYTES)
                    stream.readline()
                    self.file_offset = stream.tell()
                stream.seek(self.file_offset)
                data = stream.read(MAX_READ_BYTES)
        except OSError:
            return

        end = data.rfind(b"\n") + 1
        self.file_offset += end
        for line in data[:end].splitlines():
            try:
                event = json.loads(line)
            except (UnicodeError, ValueError):
                continue
            if (not isinstance(event, dict) or event.get("memberId") != self.member
                    or type(event.get("at")) is not int or not isinstance(event.get("detail"), dict)):
                continue
            event.pop("turnNumber", None)
            turn = turn_number(event["detail"].get("turnNumber"))
            if turn is not None:
                event["turnNumber"] = turn
            self._store(event)

    def snapshot(self, scope=None):
        with self.lock:
            self._read_file()
            selected = max(self.turns, default=None) if scope == "latest" else scope
            turns = []
            for number, records in sorted(self.turns.items()):
                events = sorted(records, key=lambda event: event["at"]) if scope is None or selected == number else []
                turn = {"turnNumber": number, "eventCount": len(records), "events": events}
                latest = max((event for event in reversed(records) if event.get("eventId")),
                             key=lambda event: event["at"], default=None)
                if latest is not None:
                    turn["eventId"] = latest["eventId"]
                turns.append(turn)
            session = sorted(self.session, key=lambda event: event["at"]) if scope in {None, "history"} else []
            return {"turns": turns, "events": session}
