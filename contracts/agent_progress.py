#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Check live scoped progress, its bound, and exact recovery after disconnect."""

from hashlib import sha256
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from runpy import run_path
from secrets import token_hex, token_urlsafe
from threading import Event, Thread
from time import monotonic, sleep

# The baseline fixture shares a filename with the production module.
baseline = run_path(str(Path(__file__).with_name("agent_execution.py")))
Member = baseline["Member"]

from agent_execution import PREFIX, ServiceAccess, create_service_handler
from zeroclaw_snapshot import TOOL_NAME


class HeldMember(Member):
    def __init__(self):
        super().__init__()
        self.provider = object()
        self.release = Event()

    def append(self, message, through, runtime, provider, request_id, *, progress=None):
        if through + 1 not in self.rows and progress is not None:
            progress({"type": "tool.finished", "name": "unapproved", "id": "unsafe", "success": True})
            progress({"type": "tool.finished", "name": TOOL_NAME, "id": "call_1", "success": True})
            progress({"type": "text.delta", "text": "Live 한글 "})
            progress({"type": "text.delta", "text": "x" * 16_384})
            progress({"type": "text.delta", "text": "after overflow"})
            assert self.release.wait(5)
        assert provider == "live"
        return super().append(message, through, runtime, "demo", request_id)


def frame(reply):
    kind = reply.readline().decode().strip().removeprefix("event: ")
    body = json.loads(reply.readline().decode().removeprefix("data: "))
    assert reply.readline() == b"\n"
    return kind, body


def check(port, credentials, member):
    request_id = token_hex(16)
    execute = PREFIX + "alpha/execute"
    receipt = PREFIX + f"alpha/turns/{request_id}?turn=1"
    body = json.dumps({"requestId": request_id, "throughTurn": 0, "message": "Fixture question."})

    def request(method, url, *, name="alpha", stream=False):
        connection = HTTPConnection("127.0.0.1", port, timeout=3)
        headers = {"Authorization": "Bearer " + credentials[name]}
        if stream:
            headers.update({"Accept": "text/event-stream", "Content-Type": "application/json"})
        connection.request(method, url, body if method == "POST" else None, headers)
        return connection, connection.getresponse()

    connection, reply = request("POST", execute, name="beta", stream=True)
    assert reply.status == 401 and json.load(reply)["status"] == "unauthorized"
    connection.close()

    connection, reply = request("POST", execute, stream=True)
    assert reply.status == 200 and reply.getheader("Content-Type").startswith("text/event-stream")
    assert frame(reply) == ("tool_finished", {"name": TOOL_NAME, "id": "call_1", "success": True})
    assert frame(reply) == ("text_delta", {"text": "Live 한글 "})
    other, pending = request("GET", receipt)
    assert pending.status == 503 and json.load(pending)["status"] == "unknown"
    other.close()
    # Close both wrappers before final commit, then recover without executing again.
    reply.close()
    connection.close()
    member.release.set()
    deadline = monotonic() + 3
    while True:
        connection, reply = request("GET", receipt)
        accepted = json.load(reply)
        connection.close()
        if reply.status == 200:
            break
        assert reply.status == 503 and monotonic() < deadline
        sleep(0.02)
    assert accepted["status"] == "accepted" and member.runs == 1
    connection, reply = request("POST", execute, stream=True)
    assert frame(reply) == ("result", {**accepted, "httpStatus": 200})
    assert reply.read() == b"" and member.runs == 1
    connection.close()
    request_id = token_hex(16)
    body = json.dumps({"requestId": request_id, "throughTurn": 1, "message": "Next fixture question."})
    connection, reply = request("POST", execute, stream=True)
    assert frame(reply)[0] == "tool_finished"
    assert frame(reply) == ("text_delta", {"text": "Live 한글 "})
    kind, result = frame(reply)
    assert kind == "result" and result["httpStatus"] == 200 and result["turn"] == 2
    assert reply.read() == b""
    connection.close()


def main():
    member = HeldMember()
    scopes = {"alpha": member, "beta": Member()}
    credentials = {name: token_urlsafe(32) for name in scopes}
    access = ServiceAccess({name: sha256(token.encode("ascii")).digest() for name, token in credentials.items()})
    try:
        create_service_handler(scopes, access, "demo", live_progress=True)
    except ValueError as error:
        assert str(error) == "Live progress requires a configured live model provider."
    else:
        raise AssertionError("Demo mode enabled live progress.")
    try:
        create_service_handler(scopes, access, "live", live_progress=True)
    except ValueError as error:
        assert str(error) == "Each service scope must support the configured model mode."
    else:
        raise AssertionError("A scope without a provider enabled live progress.")
    scopes["beta"].provider = object()
    handler = create_service_handler(scopes, access, "live", live_progress=True)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            check(server.server_port, credentials, member)
        finally:
            member.release.set()
            server.shutdown()
            worker.join()
    print("Live progress contract passed scope isolation, precommit native frames, bounds, disconnect, and exact replay.")


if __name__ == "__main__":
    main()
