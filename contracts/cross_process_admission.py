#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Prove that two demo processes share Actionbase admission for a member."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from copy import copy
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from queue import Queue
from secrets import token_hex, token_urlsafe
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from immutable_edge import expect
from nanobot_web import NanobotBrowserContract, REPO
from stateless_workspace import WorkspaceStore, actionbase_json, model_fixture


ADMISSION_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN"
SESSION_ENV = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
FIRST = "Record this first synthetic receipt."
CONTENDER = "An overlapping request must wait for the next turn."
PEER = "The other member should remain available."
NEXT = "Continue after the confirmed first turn."
ABORTED = "Fail the model before any tool starts."
RECEIPT = "Recorded once by the winning tool."
REPLIES = {FIRST: "The first receipt is recorded.", CONTENDER: "The overlapping request reached the model.",
           PEER: "The independent member completed a turn.", NEXT: "The earlier turn is present."}


def request_json(url, payload, *, method="POST", headers=None):
    request = Request(url, data=json.dumps(payload).encode() if payload is not None else None, method=method,
                      headers={"Content-Type": "application/json", **(headers or {})})
    try:
        reply = urlopen(request, timeout=30)
    except HTTPError as error:
        reply = error
    with reply:
        return reply.status, json.load(reply)


@contextmanager
def record_admissions(backend):
    """Observe the fixture host's real grants without logging owner tokens."""
    grants = {}

    class Proxy(BaseHTTPRequestHandler):
        def forward(self):
            size = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(size) if size else None
            headers = {key: value for key, value in self.headers.items()
                       if key.lower() not in {"host", "connection", "content-length"}}
            request = Request(backend + self.path, headers=headers, method=self.command, data=body)
            try:
                reply = urlopen(request, timeout=25)
            except HTTPError as error:
                reply = error
            with reply:
                content = reply.read()
                if self.command == "POST" and self.path.endswith("/claim") and reply.status == 200:
                    grant = json.loads(content)
                    if grant.get("status") == "ready":
                        grants[json.loads(body)["requestId"]] = grant
                self.send_response(reply.status)
                self.send_header("Content-Type", reply.headers.get("Content-Type", "application/json"))
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

        do_GET = do_POST = do_PUT = do_DELETE = forward

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", grants
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def dropped_response(endpoint):
    """Forward a real POST and capture its answer, then close the caller's connection."""
    observed = Queue(maxsize=1)

    class Proxy(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            observed.put(request_json(endpoint, json.loads(body)))
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_WR)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/", observed
        finally:
            server.shutdown()
            thread.join()


def display_turns(state):
    # The demo adds rendered Markdown to assistant messages on read.
    return [turn | {"payload": turn["payload"] | {"messages": [
        {key: value for key, value in row.items() if key != "assistantHtml"}
        for row in turn["payload"]["messages"]
    ]}} for turn in state["turns"]]


class CrossProcessAdmissionContract(NanobotBrowserContract):
    def __init__(self, args, logs):
        super().__init__(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.store_port,
                         args.demo_port, None, "nanobot", {}, logs)
        self.other = copy(self)
        self.other.demo_port = args.other_port
        self.other.demo_url = f"http://127.0.0.1:{args.other_port}"
        self.other.logs = logs / "other"
        self.other.logs.mkdir()
        self.peer = self.member + 1
        self.admission_token = token_urlsafe(32)
        self.external[ADMISSION_ENV] = self.admission_token

    def scope(self, stack, phase, env, *, upstream):
        first = copy(self)
        first.base_url = upstream
        stack.enter_context(first.demo(phase, env))
        stack.enter_context(self.other.demo(phase, env, tenants={"contended": self.member, "peer": self.peer}))
        return self.demo_url, self.other.demo_url + "/tenants/contended", self.other.demo_url + "/tenants/peer"

    def rows(self, member, through):
        path = f"/agent-store/v1/conversations/{member}/turns?limit={through}&throughTurn={through}"
        turns = actionbase_json(self.base_url, path)["turns"]
        self.expect_graph_turns(member, [{**turn, "turnNumber": turn["turn"]} for turn in turns])
        return turns

    def check_broker(self, ordered):
        output = self.kafka("console-consumer", "--topic", self.topic, "--from-beginning", "--max-messages", str(len(ordered)),
                            "--timeout-ms", "10000", "--property", "print.key=true", "--property", "key.separator=|")
        events = [(key, json.loads(value)) for key, value in (line.split("|", 1) for line in output.splitlines())]
        expect(events, [(str(member), {"kind": "conversation", "memberId": member, "eventId": turn["eventId"],
                                      "turnNumber": turn["turn"], "payload": turn["payload"]})
                        for member, turn in ordered], "the broker contains exactly each accepted durable event")

    def run(self):
        started = Event()
        release = Event()
        lost = {"message": FIRST, "throughTurn": 0, "runtime": "nanobot", "provider": "live", "requestId": token_hex(16)}
        contender = {**lost, "message": CONTENDER, "requestId": token_hex(16)}
        peer_request = {**lost, "message": PEER, "requestId": token_hex(16)}
        next_request = {**lost, "message": NEXT, "throughTurn": 1, "requestId": token_hex(16)}
        failed_request = {**next_request, "message": ABORTED, "requestId": token_hex(16)}
        workspace = WorkspaceStore(self.base_url, self.member)
        peer_workspace = WorkspaceStore(self.base_url, self.peer)
        memory_path = f"/agent-store/v1/memories/{self.member}?runtime=zeroclaw"
        original_memory = {"key": "fixture-key", "content": "Existing synthetic note."}

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user == ABORTED:
                return None
            if user == FIRST:
                tool = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                if tool is None:
                    started.set()
                    if not release.wait(25):
                        return None
                    return {"index": 0, "finish_reason": "tool_calls", "message": {"role": "assistant", "content": None,
                        "tool_calls": [{"id": "admissionFixtureWrite", "type": "function", "function": {
                            "name": "write_file", "arguments": json.dumps({"path": "USER.md", "content": RECEIPT}),
                        }}],
                    }}
                expect("Successfully wrote" in tool["content"], True, "only the winner executes its native tool")
            if user == NEXT:
                expect(any(row["role"] == "assistant" and row["content"] == REPLIES[FIRST] for row in messages), True,
                       "the other demo restores the accepted prior turn")
            return {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": REPLIES[user]}}

        def model_prompts(requests):
            return [next(row["content"] for row in reversed(request["messages"]) if row["role"] == "user")
                    for request in requests]

        def expect_display(row, body):
            expect(row["payload"], {"runtime": "nanobot", "requestId": body["requestId"], "messages": [
                {"role": "user", "content": body["message"]},
                {"role": "assistant", "content": REPLIES[body["message"]]},
            ]}, "durable display carries the accepted request identity and exact reply")

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with (self.worker(self.token, "admission", batch_size=1) as (worker, _),
              model_fixture(respond) as (provider, requests), record_admissions(self.base_url) as (upstream, grants)):
            env = {**provider, ADMISSION_ENV: self.admission_token}
            with self.process("contended", self.initial_group, extra_env=self.external), ExitStack() as demos:
                actionbase_json(self.base_url, memory_path, method="POST", body=original_memory)
                before_memory = actionbase_json(self.base_url, memory_path)
                first_url, other_url, peer_url = self.scope(demos, "contended", env, upstream=upstream)
                for url in (first_url, other_url, peer_url):
                    expect(actionbase_json(url, "/api/state")["throughTurn"], 0, "both processes begin at the same unoccupied cursor")
                with dropped_response(first_url + "/api/turns") as (proxy, observed), ThreadPoolExecutor(max_workers=1) as executor:
                    future = executor.submit(request_json, proxy, lost)
                    try:
                        expect(started.wait(12), True, "first demo remains inside the model while the second attempts admission")
                        status, _ = request_json(other_url + "/api/turns", contender)
                        expect(status, 409, "Actionbase blocks the overlapping independent process")
                        expect(model_prompts(requests), [FIRST], "the contender never reaches the model or a tool")
                        expect(workspace.read(), {"revision": 0, "files": {}}, "no workspace write occurred before releasing the admitted model")
                        expect(self.end_offset(), 0, "the rejected contender does not enqueue Kafka data")
                        expect(request_json(peer_url + "/api/turns", peer_request)[0], 202, "other member can finish before the disputed first turn")
                        self.wait_offset(1, worker)
                        expect(model_prompts(requests), [FIRST, PEER], "unrelated member reaches the model while winner remains blocked")
                    finally:
                        release.set()
                    accepted_status, accepted = observed.get(timeout=20)
                    expect((accepted_status, accepted["throughTurn"]), (202, 1), "actual winning acknowledgment before loss")
                    try:
                        future.result(timeout=10)
                    except RemoteDisconnected:
                        pass
                    else:
                        raise AssertionError("The local proxy unexpectedly delivered the acknowledgment")
                self.wait_offset(2, worker)
                original = self.rows(self.member, 1)[0]
                peer_row = self.rows(self.peer, 1)[0]
                expect_display(original, lost)
                expect_display(peer_row, peer_request)
                expect(accepted["workspaceRevision"], 1, "the original response identifies the committed workspace revision")
                if "eventId" in accepted:
                    expect(accepted["eventId"], original["eventId"], "the accepted event ID is the durable event ID")
                winner = grants[lost["requestId"]]
                expect((winner["eventId"], winner["turnNumber"]), (original["eventId"], 1),
                       "the original Actionbase admission grant identifies the exact durable event")
                expect(workspace.read(), {"revision": 1, "files": {"USER.md": RECEIPT}}, "managed side effect was applied exactly once")
                stale_url = f"{self.base_url}/agent-store/internal/v1/admission/{self.member}/workspace"
                stale = {"revision": 1, "files": {"USER.md": "This stale fixture grant cannot overwrite the receipt."}}
                old_owner = {"Authorization": f"Bearer {self.admission_token}", "X-Actionbase-Owner": winner["ownerToken"]}
                status, _ = request_json(stale_url, stale, method="PUT", headers=old_owner)
                expect(status, 409, "a completed owner's grant cannot mutate the managed workspace")
                expect(workspace.read(), {"revision": 1, "files": {"USER.md": RECEIPT}}, "stale grant cannot change content or revision")
                stale_memory_url = stale_url.removesuffix("workspace") + "memory?runtime=zeroclaw"
                status, _ = request_json(stale_memory_url, {**original_memory, "content": "Rejected replacement."}, headers=old_owner)
                expect(status, 409, "completed owner cannot replace a keyed entry")
                stale_delete_url = stale_memory_url + "&" + urlencode({"key": original_memory["key"]})
                status, _ = request_json(stale_delete_url, None, method="DELETE", headers=old_owner)
                expect(status, 409, "completed owner cannot delete a keyed entry")
                expect(actionbase_json(self.base_url, memory_path), before_memory, "stale grant preserves keyed data")
                expect(peer_workspace.read(), {"revision": 0, "files": {}}, "peer workspace is isolated")

                status, replay = request_json(other_url + "/api/turns", lost)
                expect((status, replay), (202, accepted), "the other process recovers the exact recent 202 acknowledgment")
                if "eventId" in replay:
                    expect(replay["eventId"], original["eventId"], "replay acknowledgment retains the original event")
                expect(self.end_offset(), 2, "receipt replay must not enqueue again")
                expect(model_prompts(requests), [FIRST, PEER, FIRST], "receipt replay does not rerun the provider")
                expect(workspace.read(), {"revision": 1, "files": {"USER.md": RECEIPT}}, "receipt replay never reruns the native tool")
                for url in (first_url, other_url):
                    state = actionbase_json(url, "/api/state")
                    expect((state["throughTurn"], display_turns(state)), (1, [original]), "both process views reflect the same canonical head")

                status, _ = request_json(first_url + "/api/turns", failed_request)
                expect(status, 502, "fixture model failure precedes any tool or managed mutation")
                expect(self.end_offset(), 2, "a safely released failed request never publishes")
                expect(workspace.read(), {"revision": 1, "files": {"USER.md": RECEIPT}}, "pre-tool failure leaves workspace unchanged")
                status, continued = request_json(other_url + "/api/turns", next_request)
                expect((status, continued["throughTurn"]), (202, 2), "a later request claims the next canonical turn")
                self.wait_offset(3, worker)
                turns = self.rows(self.member, 2)
                expect(turns[0], original, "continuing through the other demo cannot replace the first committed event")
                expect_display(turns[1], next_request)
                self.check_broker([(self.peer, peer_row), (self.member, original), (self.member, turns[1])])
                observed_calls = model_prompts(requests)
                failed_calls = [prompt for prompt in observed_calls if prompt == ABORTED]
                expect(bool(failed_calls), True, "the admitted failing request reaches the provider before release")
                expect(observed_calls, [FIRST, PEER, FIRST, *failed_calls, NEXT],
                       "only admitted requests and their provider transport retries reach the model")
                for member in (self.member, self.peer):
                    expect(self.cache("clear", member=member), 1, "remove just the member's scoped Redis conversation stream")

            with self.process("cold", self.initial_group, extra_env=self.external), ExitStack() as demos:
                first_url, other_url, peer_url = self.scope(demos, "cold", env, upstream=upstream)
                for url, expected in ((first_url, turns), (other_url, turns), (peer_url, [peer_row])):
                    state = actionbase_json(url, "/api/state")
                    expect((state["throughTurn"], display_turns(state)), (len(expected), expected),
                           "fresh demo and Actionbase processes recover exact scoped durable history")
                expect(self.rows(self.member, 2), turns, "exact cooled durable graph rows")
                expect(self.rows(self.peer, 1), [peer_row], "peer graph history survives independently")
                expect(workspace.read(), {"revision": 1, "files": {"USER.md": RECEIPT}}, "receipt bytes survive cold")
                expect(actionbase_json(self.base_url, memory_path), before_memory, "scoped keyed entry survives cold unchanged")
                status, replay = request_json(first_url + "/api/turns", next_request)
                expect((status, replay), (202, continued), "the exact latest receipt survives both demo and Actionbase restart")
                if "eventId" in replay:
                    expect(replay["eventId"], turns[-1]["eventId"], "cold replay keeps the same accepted event")
                expect(model_prompts(requests), observed_calls, "cold reconstruction and receipt replay are read-only")
                expect(self.end_offset(), 3, "read-only recovery does not publish")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18912)
    parser.add_argument("--demo-port", type=int, default=18913)
    parser.add_argument("--other-port", type=int, default=18914)
    args = parser.parse_args()
    ports = {args.store_port, args.demo_port, args.other_port}
    if len(ports) != 3 or any(port < 1 or port > 65535 for port in ports):
        parser.error("choose three distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error("build or supply an executable Agent Store distribution")
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-cross-process-admission-"))
    try:
        with ExitStack() as stack:
            # This slice covers ordinary admission; private native checkpoint mode is independent.
            previous = os.environ.pop(SESSION_ENV, None)
            if previous is not None:
                stack.callback(os.environ.__setitem__, SESSION_ENV, previous)
            CrossProcessAdmissionContract(args, logs).run()
    except (AssertionError, KeyError, ValueError, OSError, subprocess.SubprocessError) as error:
        print(f"Cross-process admission contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Cross-process admission, lost acknowledgment, and cold durable recovery passed\nLogs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
