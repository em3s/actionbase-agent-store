#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Exercise real demo process loss with both clean and effectful renewable leases."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import copy
from http.client import RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from secrets import token_hex
import signal
import subprocess
import sys
import tempfile
from threading import Event, Lock, Thread
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from cross_process_admission import ADMISSION_ENV, SESSION_ENV, CrossProcessAdmissionContract, display_turns, request_json
from immutable_edge import expect
from kafka_relay import eventually
from nanobot_web import REPO
from stateless_workspace import WorkspaceStore, actionbase_json, model_fixture


LEASE_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS"
TTL = 3
CLEAN = "Recover this request without an earlier tool effect."
BLOCKED = "This alternative request must wait for the current owner."
EFFECTFUL = "Write the receipt, then wait before replying."
NEXT = "Continue after the interrupted request."
PEER = "An independent member can send during the lease."
RECEIPT = "One durable workspace edit survived loss of the owner."
REPLIES = {CLEAN: "The same request completed once.", BLOCKED: "The alternate request reached the model.",
           EFFECTFUL: "The effectful request should not reach final acceptance.", NEXT: "The next distinct request completed.",
           PEER: "The independent request completed."}


def completion(text):
    return {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": text}}


@contextmanager
def observe_leases(backend):
    """Observe real lease grants and renewals inside the synthetic host path."""
    rows = []
    holds = {}
    lock = Lock()

    class Proxy(BaseHTTPRequestHandler):
        def forward(self):
            size = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(size) if size else None
            headers = {key: value for key, value in self.headers.items()
                       if key.lower() not in {"host", "connection", "content-length"}}
            request = Request(backend + self.path, headers=headers, method=self.command, data=body)
            try:
                reply = urlopen(request, timeout=20)
            except HTTPError as error:
                reply = error
            with reply:
                content = reply.read()
                action = self.path.rsplit("/", 1)[-1]
                if self.command == "POST" and reply.status == 200 and action in {"claim", "start", "renew"}:
                    record = (action, json.loads(body), json.loads(content), monotonic())
                    with lock:
                        rows.append(record)
                        hold = (holds.pop(record[1]["requestId"], None)
                                if action == "claim" and record[2].get("status") == "ready" else None)
                    if hold is not None:
                        arrived, release = hold
                        arrived.set()
                        release.wait(8)
                try:
                    self.send_response(reply.status)
                    self.send_header("Content-Type", reply.headers.get("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(content)))
                    self.end_headers()
                    self.wfile.write(content)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        do_GET = do_POST = do_PUT = do_DELETE = forward

        def log_message(self, *_):
            pass

    def read(request_id, action, owner=None):
        with lock:
            return [(body, response, observed) for step, body, response, observed in rows
                    if step == action and body.get("requestId") == request_id
                    and (owner is None or body.get("ownerToken") == owner)]

    def hold_ready(request_id):
        arrived, release = Event(), Event()
        with lock:
            holds[request_id] = (arrived, release)
        return arrived, release

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", read, hold_ready
        finally:
            server.shutdown()
            thread.join()


class CrashLeaseContract(CrossProcessAdmissionContract):
    def __init__(self, args, logs):
        super().__init__(args, logs)
        self.external[LEASE_ENV] = str(TTL)
        self.browser_channel = args.browser_channel

    @contextmanager
    def killable_demo(self, name, upstream, env):
        with (self.logs / f"owner-{name}.log").open("wb") as log:
            process = subprocess.Popen([
                "uv", "run", "--no-env-file", "examples/nanobot_web.py", "--base-url", upstream,
                "--port", str(self.demo_port), "--member-id", str(self.member),
            ], cwd=REPO, env={**os.environ, **env}, start_new_session=True, stdout=log, stderr=log)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError("fixture owner demo exited before startup")
                    try:
                        with urlopen(self.demo_url, timeout=2) as response:
                            return response.status == 200
                    except (URLError, TimeoutError):
                        return False

                eventually("fixture owner demo is ready", ready)
                yield process
            finally:
                if process.poll() is None:
                    self.stop_owner(process)

    @staticmethod
    def stop_owner(process):
        expect(process.poll(), None, "owner process is still live at the crash boundary")
        os.killpg(process.pid, signal.SIGKILL)
        expect(process.wait(timeout=10), -signal.SIGKILL, "actual process was killed without graceful release")
        return monotonic()

    @staticmethod
    def expect_disconnected(future):
        try:
            future.result(timeout=8)
        except (RemoteDisconnected, ConnectionResetError):
            return
        except URLError as error:
            if isinstance(error.reason, (RemoteDisconnected, ConnectionResetError)):
                return
            raise
        raise AssertionError("A killed owner surprisingly returned an HTTP response")

    def stale(self, request_id, observed, leased, *, revision):
        body, grant, _ = leased
        identity = {"requestId": request_id, "inputHash": body["inputHash"], "ownerToken": grant["ownerToken"]}
        headers = {"Authorization": f"Bearer {self.admission_token}"}
        url = f"{self.base_url}/agent-store/internal/v1/admission/{self.member}"
        event = {"eventId": grant["eventId"], "turnNumber": grant["turnNumber"], "payload": {
            "runtime": "nanobot", "requestId": request_id, "messages": [{"role": "user", "content": "Expired synthetic proposal."}],
        }}
        expect(request_json(url + "/renew", identity, headers=headers)[0], 409, "the expired owner cannot renew")
        expect(request_json(url + "/complete", {**identity, "event": event}, headers=headers)[0], 409,
               "the expired owner cannot finish or publish its event")
        expect(request_json(url + "/workspace", {"revision": revision, "files": {"USER.md": "An expired edit."}},
                            method="PUT", headers={**headers, "X-Actionbase-Owner": grant["ownerToken"]})[0],
               409, "the expired owner cannot perform a real managed write")
        expect(len(observed(request_id, "claim")) >= 1, True, "stale probe uses evidence from a real admitted owner")

    def continue_in_browser(self, endpoint, interrupted):
        """Replay the fixture's actual old ID from a new browser and accept a new send."""
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(channel=self.browser_channel)
            try:
                page = browser.new_page()
                page.goto(endpoint.removesuffix("/api/turns") + "/", wait_until="domcontentloaded")
                browser_expect(page.locator("#member")).to_have_text(f"Member {self.member}")
                page.locator("#provider").select_option("live")
                page.locator("#message").fill(interrupted["message"])
                # The earlier fixture request came from the killed process; use its exact request ID on retry.
                page.route(endpoint, lambda route: route.continue_(post_data=json.dumps(interrupted)), times=1)
                with page.expect_response(endpoint) as replay:
                    page.locator("#message").press("Enter")
                expect(replay.value.status, 409, "real browser receives the terminal interrupted receipt")
                browser_expect(page.locator("[data-delivery=failed]")).to_contain_text("Turn interrupted · Saved changes kept")
                browser_expect(page.locator("#message")).to_have_value("")
                page.locator("#message").fill(NEXT)
                with page.expect_response(endpoint) as send:
                    page.locator("#message").press("Enter")
                response = send.value
                payload = response.request.post_data_json
                expect((payload["message"], payload["throughTurn"]), (NEXT, 1), "fresh browser send uses the free turn")
                expect(payload["requestId"] == interrupted["requestId"], False, "browser sends a distinct request identity")
                browser_expect(page.locator(".message-body").last).to_have_text(REPLIES[NEXT])
                return response.status, response.json(), payload
            finally:
                browser.close()

    def run_baseline(self):
        """Demonstrate the prior build retains an owner after actual process loss."""
        started, release = Event(), Event()
        original = {"message": CLEAN, "throughTurn": 0, "runtime": "nanobot", "provider": "live", "requestId": token_hex(16)}
        competing = {**original, "message": BLOCKED, "requestId": token_hex(16)}

        def hold_model(request):
            started.set()
            release.wait(20)
            return None

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with (patch.dict(os.environ), model_fixture(hold_model) as (provider, requests),
              self.process("baseline", self.initial_group, extra_env=self.external), ThreadPoolExecutor(max_workers=1) as executor):
            os.environ.pop(SESSION_ENV, None)
            env = {**provider, ADMISSION_ENV: self.admission_token}
            with self.other.demo("baseline", env, tenants={"contended": self.member}), self.killable_demo("baseline", self.base_url, env) as owner:
                inflight = executor.submit(request_json, self.demo_url + "/api/turns", original)
                try:
                    expect(started.wait(12), True, "the previous build actually admitted the request to the model")
                    death = self.stop_owner(owner)
                    self.expect_disconnected(inflight)
                finally:
                    release.set()
                eventually("wait beyond the candidate lease length", lambda: monotonic() - death > TTL + 0.15, timeout=TTL + 5)
                status, _ = request_json(self.other.demo_url + "/tenants/contended/api/turns", competing)
                expect(status, 409, "previous build leaves the dead owner's turn reserved beyond the proposed lease")
                expect(len(requests), 1, "older claimant never reaches the model after process loss")
                expect(self.end_offset(), 0, "crash and permanently blocked claimant publish nothing")
                self.expect_graph_turns(self.member, [])

    def run(self):
        first_clean = Event()
        stop_clean = Event()
        second_clean = Event()
        finish_clean = Event()
        effect_written = Event()
        stop_effect = Event()
        clean_calls = 0

        def respond(request):
            nonlocal clean_calls
            messages = request["messages"]
            prompt = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if prompt == CLEAN:
                clean_calls += 1
                if clean_calls == 1:
                    first_clean.set()
                    stop_clean.wait(25)
                    return None
                second_clean.set()
                if not finish_clean.wait(15):
                    return None
            if prompt == EFFECTFUL:
                tool = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                if tool is None:
                    return {"index": 0, "finish_reason": "tool_calls", "message": {"role": "assistant", "content": None,
                        "tool_calls": [{"id": "leaseFixtureWrite", "type": "function", "function": {
                            "name": "write_file", "arguments": json.dumps({"path": "USER.md", "content": RECEIPT}),
                        }}],
                    }}
                expect("Successfully wrote" in tool["content"], True, "owner is held only after a successful native workspace write")
                effect_written.set()
                stop_effect.wait(25)
                return None
            return completion(REPLIES[prompt])

        def body(text, through):
            return {"message": text, "throughTurn": through, "runtime": "nanobot", "provider": "live", "requestId": token_hex(16)}

        def prompts(requests):
            return [next(row["content"] for row in reversed(request["messages"]) if row["role"] == "user") for request in requests]

        def grant_for(request, index):
            entries = observed(request["requestId"], "claim")
            expect(len(entries) > index, True, "fixture observed the host's successful claim")
            return entries[index]

        def expired(request, grant, death):
            def past_deadline():
                renewals = observed(request["requestId"], "renew", grant[1]["ownerToken"])
                latest = max([death, *(stamp for _, _, stamp in renewals)])
                return monotonic() - latest > TTL + 0.15

            eventually("the dead owner's last possible renewable lease elapsed", past_deadline, timeout=TTL + 8)

        clean, blocked, effectful, next_turn, peer = (body(CLEAN, 0), body(BLOCKED, 0), body(EFFECTFUL, 1), body(NEXT, 1), body(PEER, 0))
        expected_workspace = {"revision": 1, "files": {"USER.md": RECEIPT}}
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with (patch.dict(os.environ), self.worker(self.token, "lease", batch_size=1) as (worker, _),
              model_fixture(respond) as (provider, requests), observe_leases(self.base_url) as (upstream, observed, hold_ready)):
            os.environ.pop(SESSION_ENV, None)
            env = {**provider, ADMISSION_ENV: self.admission_token}
            reviewer = copy(self.other)
            reviewer.base_url = upstream
            first_url = self.demo_url + "/api/turns"
            contender_url = self.other.demo_url + "/tenants/contended/api/turns"
            peer_url = self.other.demo_url + "/tenants/peer/api/turns"
            workspace = WorkspaceStore(self.base_url, self.member)
            with self.process("lease", self.initial_group, extra_env=self.external), reviewer.demo(
                "lease", env, tenants={"contended": self.member, "peer": self.peer},
            ), ThreadPoolExecutor(max_workers=1) as executor:
                try:
                    with self.killable_demo("clean", upstream, env) as owner:
                        interrupted = executor.submit(request_json, first_url, clean)
                        expect(first_clean.wait(12), True, "owner entered the real loopback model")
                        original = grant_for(clean, 0)
                        expect(original[1]["leaseDurationMs"], TTL * 1000, "fixture uses the configured short lease")
                        starts = observed(clean["requestId"], "start", original[1]["ownerToken"])
                        expect(len(starts), 1, "the host started the admitted execution")
                        eventually("healthy owner remains renewing longer than a full lease", lambda: (
                            monotonic() - starts[0][2] > TTL + 0.1
                            and len(observed(clean["requestId"], "renew", original[1]["ownerToken"])) >= 2
                        ), timeout=10)
                        expect(request_json(contender_url, blocked)[0], 409, "valid heartbeat prevents takeover after the original lease length")
                        expect(self.end_offset(), 0, "healthy overlap and rejected contender have published nothing")
                        expect(request_json(peer_url, peer)[0], 202, "peer member completes while owner remains blocked")
                        self.wait_offset(1, worker)
                        expect(prompts(requests), [CLEAN, PEER], "only the admitted owner and peer reached the provider")
                        death = self.stop_owner(owner)
                        self.expect_disconnected(interrupted)
                        stop_clean.set()
                    expired(clean, original, death)
                    expect(self.end_offset(), 1, "killing the first owner published no unaccepted event")
                    ready, forward_ready = hold_ready(clean["requestId"])
                    resumed = executor.submit(request_json, contender_url, clean)
                    try:
                        try:
                            expect(ready.wait(8), True, "the successor READY grant reached the proxy before the demo could start")
                            replacement = grant_for(clean, 1)
                            recovery_url = f"{self.base_url}/agent-store/internal/v1/admission/{self.member}/recover"
                            expect(request_json(recovery_url, replacement[0],
                                                headers={"Authorization": f"Bearer {self.admission_token}"})[0], 409,
                                   "non-granting recovery leaves the successor READY attempt pending")
                        finally:
                            forward_ready.set()
                        expect(second_clean.wait(12), True, "successor still starts the exact clean request")
                        successor_starts = observed(clean["requestId"], "start", replacement[1]["ownerToken"])
                        expect(len(successor_starts), 1, "recovery did not rotate the successor's original READY token")
                        expect(replacement[1]["ownerToken"] == original[1]["ownerToken"], False, "recovery uses a fresh owner token")
                        expect((replacement[1]["eventId"], replacement[1]["turnNumber"]),
                               (original[1]["eventId"], 1), "clean handoff preserves the request's event identity")
                        self.stale(clean["requestId"], observed, original, revision=0)
                        expect(workspace.read(), {"revision": 0, "files": {}}, "stale attempts cannot add a workspace or effects")
                    finally:
                        finish_clean.set()
                    status, receipt = resumed.result(timeout=12)
                    expect((status, receipt["throughTurn"]), (202, 1), "new owner completes the same request once")
                    self.wait_offset(2, worker)
                    clean_row = self.rows(self.member, 1)[0]
                    expect((clean_row["eventId"], clean_row["payload"]["requestId"]),
                           (original[1]["eventId"], clean["requestId"]), "only the resumed event is durable")
                    peer_row = self.rows(self.peer, 1)[0]

                    with self.killable_demo("effectful", upstream, env) as owner:
                        interrupted = executor.submit(request_json, first_url, effectful)
                        expect(effect_written.wait(12), True, "owner reached provider after actual managed tool commit")
                        effect_grant = grant_for(effectful, 0)
                        expect(workspace.read(), expected_workspace, "managed effect is durable before the process is killed")
                        expect(self.end_offset(), 2, "no conversational Kafka event precedes final completion")
                        expect(any(prompts(requests).count(name) != count for name, count in ((CLEAN, 2), (PEER, 1), (EFFECTFUL, 2))),
                               False, "proof reached only the planned work and native write calls")
                        death = self.stop_owner(owner)
                        self.expect_disconnected(interrupted)
                        stop_effect.set()
                    expired(effectful, effect_grant, death)
                    status, interruption = request_json(contender_url, effectful)
                    expect((status, interruption.get("interrupted"), interruption.get("managedChangesPreserved")), (409, True, True),
                           "expired effectful request is explicitly interrupted with effects preserved")
                    self.stale(effectful["requestId"], observed, effect_grant, revision=1)
                    expect(workspace.read(), expected_workspace, "fencing preserves exact prior workspace revision and bytes")
                    expect(self.end_offset(), 2, "an interrupted request cannot enqueue a turn")
                    expect(prompts(requests), [CLEAN, PEER, CLEAN, EFFECTFUL, EFFECTFUL], "the effectful request never reruns")
                    if self.browser_channel:
                        status, receipt, next_turn = self.continue_in_browser(contender_url, effectful)
                    else:
                        status, receipt = request_json(contender_url, next_turn)
                    expect((status, receipt["throughTurn"]), (202, 2), "a distinct request succeeds at the still-free canonical turn")
                    self.wait_offset(3, worker)
                    expect(request_json(contender_url, effectful)[0], 409, "the old effectful request still cannot rerun after a new turn")
                    rows = self.rows(self.member, 2)
                    expect(rows[0], clean_row, "later work preserves the recovered first event")
                    expect((rows[1]["payload"]["requestId"], rows[1]["eventId"] == effect_grant[1]["eventId"]),
                           (next_turn["requestId"], False), "accepted next event is distinct from the interrupted candidate")
                    self.check_broker([(self.peer, peer_row), (self.member, rows[0]), (self.member, rows[1])])
                    expect(prompts(requests), [CLEAN, PEER, CLEAN, EFFECTFUL, EFFECTFUL, NEXT], "no stale or interrupted owner reaches the provider again")
                    for member in (self.member, self.peer):
                        expect(self.cache("clear", member=member), 1, "clear only each fixture member's Redis stream")
                finally:
                    stop_clean.set()
                    finish_clean.set()
                    stop_effect.set()

            with self.process("cold", self.initial_group, extra_env=self.external), self.killable_demo("cold", upstream, env), reviewer.demo(
                "cold", env, tenants={"contended": self.member, "peer": self.peer},
            ):
                for url, expected in ((self.demo_url, rows), (self.other.demo_url + "/tenants/contended", rows),
                                      (self.other.demo_url + "/tenants/peer", [peer_row])):
                    state = actionbase_json(url, "/api/state")
                    expect((state["throughTurn"], display_turns(state)), (len(expected), expected),
                           "new processes recover the exact scoped conversation with Redis cleared")
                expect(self.rows(self.member, 2), rows, "cooled exact v3 history")
                expect(self.rows(self.peer, 1), [peer_row], "cooled independent member history")
                expect(workspace.read(), expected_workspace, "interrupted owner's effect survives cold without a duplicate")
                expect(prompts(requests), [CLEAN, PEER, CLEAN, EFFECTFUL, EFFECTFUL, NEXT], "cold reads invoke no model")
                expect(self.end_offset(), 3, "cold reads publish no event")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18912)
    parser.add_argument("--demo-port", type=int, default=18913)
    parser.add_argument("--other-port", type=int, default=18914)
    parser.add_argument("--browser-channel", help="Verify the interrupted notice and next send in an installed browser")
    parser.add_argument("--baseline", action="store_true", help="Verify process-loss blocking on the pre-lease build")
    args = parser.parse_args()
    ports = {args.store_port, args.demo_port, args.other_port}
    if len(ports) != 3 or any(port < 1 or port > 65535 for port in ports):
        parser.error("choose three distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error("build or supply an executable Agent Store distribution")
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-admission-crash-lease-"))
    try:
        contract = CrashLeaseContract(args, logs)
        if args.baseline:
            contract.run_baseline()
        else:
            contract.run()
    except (AssertionError, KeyError, OSError, PlaywrightError, ValueError, subprocess.SubprocessError) as error:
        print(f"Admission crash and lease contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    result = ("Previous build remains blocked after real owner process loss" if args.baseline else
              "Admission heartbeat, clean process-loss takeover, effectful fencing and cold recovery passed")
    print(f"{result}\nLogs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
