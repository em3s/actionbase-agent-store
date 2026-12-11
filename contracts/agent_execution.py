#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Exercise the scoped service protocol with a controllable admitted projection."""

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from secrets import token_hex, token_urlsafe
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from agent_execution import PREFIX, ServiceAccess, create_service_handler
from nanobot_checkpoint import CheckpointError
from repository import RepositoryError
from zeroclaw_snapshot import FORMAT


class Member:
    checkpoint_runtime = "zeroclaw"
    admission = object()
    mixed_checkpoints = recovery_mode = None
    provider = None

    def __init__(self):
        self.repository = self.checkpoints = self
        self.visible = True
        self.lose_reply = False
        self.rows = {}
        self.runs = 0
        self.reads = 0

    def append(self, message, through, runtime, provider, request_id):
        assert runtime == self.checkpoint_runtime and provider == "demo"
        prior = self.rows.get(through + 1)
        if prior:
            if prior["payload"]["requestId"] != request_id or prior["payload"]["messages"][0]["content"] != message:
                raise RepositoryError(409, "Synthetic identity conflict.")
        else:
            self.runs += 1
            self.rows[through + 1] = {"turn": through + 1, "eventId": "zeroclaw:" + token_hex(16), "payload": {
                "requestId": request_id, "runtime": runtime,
                "messages": [{"role": "user", "content": message}, {"role": "assistant", "content": "Public response."}],
            }}
        if self.lose_reply:
            raise RepositoryError(503, "Synthetic response loss.", delivery_uncertain=True)
        return {"throughTurn": through + 1}

    def read_window(self, turn, limit):
        self.reads += 1
        assert limit == 1
        return 200, {"turns": [self.rows[turn]] if turn in self.rows else []}

    def _read_state(self, turn, event_id, deadline):
        assert monotonic() < deadline and event_id == self.rows[turn]["eventId"]
        if not self.visible:
            raise CheckpointError(503, "pending", "Private state not yet durable.")
        return {"format": FORMAT, "version": 2, "history_has_trim_breadcrumb": False, "history": [
            {"role": "user", "content": "Private checkpoint fixture."},
            {"role": "assistant", "content": "Private checkpoint fixture response."},
            *self.rows[turn]["payload"]["messages"],
        ]}


def check(port, credentials, alpha, beta):
    request_id = token_hex(16)
    raw = "  /clear is text\n한글 입력.  "
    original = {"requestId": request_id, "throughTurn": 0, "message": raw}

    def call(method, route, *, token=None, data=None, extra_headers=()):
        connection = HTTPConnection("127.0.0.1", port, timeout=5)
        body = data if isinstance(data, bytes) else json.dumps(data).encode() if data is not None else None
        connection.putrequest(method, route)
        if token is not None:
            connection.putheader("Authorization", f"Bearer {token}")
        for name, value in extra_headers:
            connection.putheader(name, value)
        if body is not None:
            connection.putheader("Content-Length", str(len(body)))
            connection.putheader("Content-Type", "application/json")
        connection.endheaders(body)
        try:
            reply = connection.getresponse()
            assert reply.getheader("Cache-Control") == "no-store"
            return reply.status, json.load(reply)
        finally:
            connection.close()

    execute = PREFIX + "alpha/execute"
    query = PREFIX + f"alpha/turns/{request_id}?turn=1"
    token = credentials["alpha"]
    assert call("GET", "/api/state", token=token)[0] == 404
    assert call("POST", execute, data=original)[0] == 401
    assert call("POST", execute, token=credentials["beta"], data=original)[0] == 401
    assert call("POST", execute, token=token, data=original,
                extra_headers=(("Authorization", f"Bearer {token}"),))[0] == 401
    assert call("GET", PREFIX + f"beta/turns/{request_id}?turn=1", token=token)[0] == 401
    assert alpha.runs == beta.runs == alpha.reads == beta.reads == 0
    for invalid in (original | {"memberId": 42}, original | {"message": "   "},
                    original | {"message": " " * 2000 + "x"}, original | {"message": "forbidden\x7f"},
                    original | {"message": "nul\0"}, original | {"message": token}, original | {"throughTurn": True}):
        assert call("POST", execute, token=token, data=invalid) == (400, {"status": "not_sent"})
    assert call("POST", execute, token=token, data=b'{"message":"a","message":"b"}') == (400, {"status": "not_sent"})
    assert alpha.runs == 0
    assert call("GET", query, token=token)[1]["status"] == "unknown"
    assert alpha.runs == 0  # Query never claims or executes.

    alpha.visible = False
    assert call("POST", execute, token=token, data=original) == (503, {
        "status": "unknown", "requestId": request_id, "turn": 1,
    })
    alpha.visible = True
    alpha.lose_reply = True
    assert call("POST", execute, token=token, data=original)[0] == 503
    status, accepted = call("GET", query, token=token)
    assert status == 200 and accepted == {
        "status": "accepted", "requestId": request_id, "turn": 1,
        "eventId": alpha.rows[1]["eventId"], "runtime": "zeroclaw", "messages": [
            {"role": "user", "content": raw}, {"role": "assistant", "content": "Public response."},
        ],
    }
    alpha.lose_reply = False
    assert call("POST", execute, token=token, data=original) == (200, accepted)
    assert alpha.runs == 1
    assert call("POST", execute, token=token, data=original | {"message": "different"})[0] == 409
    assert call("GET", PREFIX + f"alpha/turns/{token_hex(16)}?turn=1", token=token)[0] == 404
    assert call("GET", PREFIX + f"beta/turns/{request_id}?turn=1", token=credentials["beta"])[1]["status"] == "unknown"
    assert beta.runs == 0


def main():
    scopes = {"alpha": Member(), "beta": Member()}
    credentials = {name: token_urlsafe(32) for name in scopes}
    with TemporaryDirectory(prefix="agent-execution-contract-") as directory:
        path = Path(directory) / "service.json"
        path.write_text(json.dumps(credentials))
        path.chmod(0o600)
        access = ServiceAccess.from_file(path, scopes)
        handler = create_service_handler(scopes, access, "demo")
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                check(server.server_port, credentials, scopes["alpha"], scopes["beta"])
            finally:
                server.shutdown()
                worker.join()
    print("Agent execution contract passed scoped bearer, no-send, lost reply, exact raw input, and accepted projection.")


if __name__ == "__main__":
    main()
