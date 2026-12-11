#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Verify private native checkpoint send and restore against a loopback HTTP fixture."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from threading import Thread
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from nanobot_checkpoint import COMPLETED_SESSION_FORMAT, CheckpointError, NanobotCheckpointTransport


TOKEN = "fixture-session-auth-only"
PRIVATE = "fixture-private-tool-result-only"
SESSION = "/agent-store/internal/v1/sessions/42"
HISTORY = "/agent-store/v1/conversations/42/turns"
DISPLAY = [{"turn": index, "eventId": f"nanobot:event-{index}", "payload": {"runtime": "nanobot"}}
           for index in (1, 2)]


def checkpoint(start):
    return {"format": COMPLETED_SESSION_FORMAT, "start": start,
            "messages": [{"role": "tool", "content": PRIVATE}],
            "state": {"metadata": {}}}


class Fixture(BaseHTTPRequestHandler):
    requests = []
    failure = None
    post_reply = None
    redirect_target = None
    mismatch = False

    def log_message(self, *_args):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.requests.append((self.command, self.path, self.headers.get("Authorization"), request))
        assert self.path == SESSION + "/turns"
        if self.redirect_target:
            self.send_response(307)
            self.send_header("Location", self.redirect_target)
            self.end_headers()
            return
        if self.post_reply is not None:
            self.reply(*self.post_reply)
            return
        self.reply(202, {"eventId": request["eventId"], "cached": True})

    def do_GET(self):
        path = urlsplit(self.path)
        query = parse_qs(path.query)
        self.requests.append((self.command, path.path, self.headers.get("Authorization"), query))
        if path.path == HISTORY:
            assert query == {"limit": ["2"], "throughTurn": ["2"]}
            self.reply(200, {"turns": DISPLAY})
            return
        if path.path == "/redirected":
            raise AssertionError("Private native request followed a redirect.")
        assert path.path == SESSION + "/checkpoint"
        if self.failure is not None:
            status, message = self.failure
            self.reply(status, {"message": message, "secret": PRIVATE})
            return
        assert query["runtime"] == ["nanobot"] and query["format"] == [COMPLETED_SESSION_FORMAT]
        turn = int(query["throughTurn"][0])
        event_id = DISPLAY[turn - 1]["eventId"]
        assert query["eventId"] == [event_id]
        self.reply(200, {
            "runtime": "nanobot", "format": COMPLETED_SESSION_FORMAT, "turnNumber": turn,
            "eventId": event_id if not self.mismatch else "nanobot:other",
            "state": checkpoint(turn - 1),
        })


def expect_failure(reason, operation, *, uncertain=False):
    try:
        operation()
    except CheckpointError as error:
        assert error.reason == reason, error.reason
        assert error.delivery_uncertain is uncertain
        assert PRIVATE not in str(error) and TOKEN not in str(error)
    else:
        raise AssertionError(f"The checkpoint transport did not report {reason}.")


def verify(base):
    transport = NanobotCheckpointTransport(base, 42, TOKEN)
    original = {"eventId": DISPLAY[0]["eventId"], "turnNumber": 1, "payload": {"runtime": "nanobot"}}
    status, ack = transport.append(original, checkpoint(0))
    assert status == 202 and ack == {"eventId": original["eventId"], "cached": True}
    assert Fixture.requests[-1] == ("POST", SESSION + "/turns", f"Bearer {TOKEN}",
                                    original | {"checkpoint": {"runtime": "nanobot",
                                                               "format": COMPLETED_SESSION_FORMAT,
                                                               "state": checkpoint(0)}})
    assert "checkpoint" not in original
    assert transport.load_chain(0) == ()
    assert transport.load_chain(2) == (checkpoint(0), checkpoint(1))
    assert Fixture.requests[-3][0:3] == ("GET", HISTORY, None)
    assert all(item[2] == f"Bearer {TOKEN}" for item in Fixture.requests[-2:])

    before = len(Fixture.requests)
    mixed = [DISPLAY[0], DISPLAY[1] | {"payload": {"runtime": "zeroclaw"}}]
    expect_failure("unsupported", lambda: transport.load_chain(2, history=mixed))
    expect_failure("stale", lambda: transport.load_chain(2, history=DISPLAY[1:]))
    expect_failure("unsupported", lambda: transport.load_chain(101))
    oversized = checkpoint(0)
    oversized["messages"] *= 10_000
    expect_failure("limit", lambda: transport.append(original, oversized))
    assert len(Fixture.requests) == before

    for status, message, outcome in (
        (409, "Native checkpoint is unavailable for this turn", "absent"),
        (409, "Native checkpoint provenance does not match", "stale"),
        (503, "Native checkpoint turn is awaiting durable apply", "pending"),
        (503, PRIVATE, "unavailable"),
        (401, PRIVATE, "authorization"),
    ):
        Fixture.failure = status, message
        expect_failure(outcome, lambda: transport.load_chain(1, history=DISPLAY[:1]))
    Fixture.failure = None
    Fixture.mismatch = True
    expect_failure("stale", lambda: transport.load_chain(1, history=DISPLAY[:1]))
    Fixture.mismatch = False

    for status, reply, reason, uncertain in (
        (403, {"message": PRIVATE}, "authorization", False),
        (503, {"message": PRIVATE}, "unavailable", True),
        (202, {"eventId": "nanobot:mismatch", "cached": True}, "invalid", True),
    ):
        Fixture.post_reply = status, reply
        expect_failure(reason, lambda: transport.append(original, checkpoint(0)), uncertain=uncertain)
    Fixture.post_reply = None

    Fixture.redirect_target = base + "/redirected"
    before = len(Fixture.requests)
    expect_failure("unavailable", lambda: transport.append(original, checkpoint(0)), uncertain=True)
    assert len(Fixture.requests) == before + 1


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            verify(f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            thread.join()
    print("Private checkpoint HTTP encoding, exact event chain, size limits, and failure handling passed.")
