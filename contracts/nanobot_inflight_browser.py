#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Resume an actual Nanobot browser send after its host dies at a durable read."""

import argparse
from contextlib import contextmanager, nullcontext
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe
import signal
import subprocess
from tempfile import mkdtemp
from threading import Event, Lock, Thread
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg
from playwright.sync_api import expect as browser_expect, sync_playwright

from admission_crash_lease import LEASE_ENV, CrashLeaseContract
from backend_parity_browser import DSN_ENV, unused_actionbase
from cross_process_admission import ADMISSION_ENV, request_json
from immutable_edge import expect
from kafka_relay import eventually
from nanobot_web import REPO
from native_nanobot_browser import TOKEN_ENV, completion, tool_call, wire
from stateless_workspace import actionbase_json, model_fixture

PREFIX = "Establish a completed native prefix."
PREFIX_REPLY = "The completed prefix is intact."
PEER = "Keep an independent peer conversation."
PEER_REPLY = "The peer turn is intact."
PENDING = "Read the current profile once, then finish this exact request."
FINAL_REPLY = "The original durable read result was recovered."
READ_ID = "nanobot-inflight-fixture-read"
READ_FORMAT = "nanobot-0.5.0-read-checkpoint-v1"


@contextmanager
def observe_checkpoint(backend, extra_actions=()):
    records = []
    lock = Lock()
    actions = {"claim", "tool-checkpoint-save", "tool-checkpoint-read", *extra_actions}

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
                payload = reply.read()
                action = self.path.rsplit("/", 1)[-1]
                if self.command == "POST" and reply.status == 200 and action in actions:
                    with lock:
                        records.append((action, json.loads(body), json.loads(payload)))
                try:
                    self.send_response(reply.status)
                    self.send_header("Content-Type", reply.headers.get("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        do_GET = do_POST = do_PUT = do_DELETE = forward

        def log_message(self, *_):
            pass

    def observed(identity, action):
        with lock:
            return [(body, reply) for kind, body, reply in records
                    if kind == action and body.get("requestId") == identity]

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", observed
        finally:
            server.shutdown()
            thread.join()


class InflightBrowser(CrashLeaseContract):
    recovery_flag = "--recover-nanobot-read"

    def __init__(self, args, logs, backend):
        super().__init__(args, logs)
        self.backend = backend
        self.actionbase = backend == "actionbase"
        self.session_token = token_urlsafe(32)
        self.external[TOKEN_ENV] = self.session_token
        self.external[LEASE_ENV] = "4"
        self.peer_url = self.demo_url + "/tenants/peer"
        self.main_url = self.demo_url + "/tenants/main"

    @contextmanager
    def host(self, upstream, env, phase):
        packages = [] if self.actionbase else ["--with", "psycopg[binary]==3.3.10"]
        command = ["uv", "run", "--no-env-file", *packages, "examples/nanobot_web.py",
                   "--backend", self.backend, "--base-url", upstream,
                   "--port", str(self.demo_port), self.recovery_flag, "--native-runtime", "nanobot",
                   "--tenant", f"main={self.member}", "--tenant", f"peer={self.peer}"]
        with (self.logs / f"demo-{phase}.log").open("wb") as log:
            process = subprocess.Popen(command, cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"recovery demo failed at startup ({phase})")
                    try:
                        with urlopen(self.main_url + "/", timeout=2) as response:
                            return response.status == 200
                    except (URLError, TimeoutError):
                        return False

                eventually("recovery demo starts", ready)
                yield process
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()

    def sql_expect_heads(self, through):
        with psycopg.connect(os.environ[DSN_ENV]) as database:
            heads = database.execute(
                "SELECT member_id,head FROM agent_demo.members WHERE member_id IN (%s,%s)",
                (self.member, self.peer),
            ).fetchall()
            turns = database.execute(
                "SELECT member_id,turn FROM agent_demo.turns WHERE member_id IN (%s,%s) ORDER BY member_id,turn",
                (self.member, self.peer),
            ).fetchall()
        expect(dict(heads), {self.member: through, self.peer: 1}, "scoped SQL head and isolated peer")
        expect(turns, [*((self.member, turn) for turn in range(1, through + 1)), (self.peer, 1)],
               "only accepted logical turns are in PostgreSQL")

    def sql_read_checkpoint(self, request_id):
        with psycopg.connect(os.environ[DSN_ENV]) as database:
            return database.execute(
                "SELECT a.status,a.owner_token,a.deadline > clock_timestamp(),a.has_effects,a.event_id,"
                "a.tool_checkpoint_digest,c.event_id,c.through_turn,c.format,c.state "
                "FROM agent_demo.turn_attempts a LEFT JOIN agent_demo.turn_tool_checkpoints c "
                "ON c.member_id=a.member_id AND c.request_id=a.request_id AND c.input_hash=a.input_hash "
                "WHERE a.member_id=%s AND a.request_id=%s",
                (self.member, request_id),
            ).fetchone()

    def sql_saved_checkpoint(self, request_id, original):
        row = self.sql_read_checkpoint(request_id)
        expect((row[0], row[2], row[3]), ("running", True, False), "live lease owns a read-only checkpoint")
        expect((row[6], row[7], row[8]), (row[4], 1, READ_FORMAT), "SQL checkpoint preserves event, cursor and type")
        expect(sha256(row[9]).digest() == row[5], True, "durable checkpoint matches its SQL digest")
        expect(original in wire(json.loads(row[9])), True, "durable SQL checkpoint contains exact prior read")
        return row

    def sql_expired_checkpoint(self, request_id, before):
        def expired():
            row = self.sql_read_checkpoint(request_id)
            expect(row[1] == before[1] and row[4:] == before[4:], True,
                   "SQL read checkpoint and original owner identity survived host termination")
            return row[2] is False

        eventually("database clock expires original owner's lease", expired)

    def sql_completed_checkpoint(self, request_id, event_id):
        row = self.sql_read_checkpoint(request_id)
        expect((row[0], row[1], row[2], row[4]), ("completed", None, None, event_id),
               "same admitted SQL event completed with no active lease")
        expect(row[5] is None and row[9] is None, True, "completed attempt no longer carries an in-flight read checkpoint")
        self.sql_expect_heads(2)

    def run_inflight(self):
        source = f"original-private-tool-{token_hex(12)}"
        replacement = f"replacement-private-tool-{token_hex(12)}"
        peer_marker = f"unrelated-peer-{token_hex(12)}"
        provider_blocked, release_dead_host, recovered = Event(), Event(), Event()
        results = []
        if self.actionbase:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user == PREFIX:
                expect(peer_marker in wire(messages), False, "peer state is absent from the prefix")
                return completion(PREFIX_REPLY)
            if user == PEER:
                expect(source in wire(messages) or PREFIX in wire(messages), False, "peer receives no primary state")
                return completion(PEER_REPLY)
            resuming = user.startswith("Continue the interrupted request from the saved")
            if resuming:
                expect(provider_blocked.is_set(), True, "trusted native continuation follows the crashed request")
                expect(sum(row["role"] == "user" and row["content"] == PENDING for row in messages), 1,
                       "original pending user occurs once in native history")
                expect(request.get("tools") or [], [], "resumed final model cannot request another tool")
            else:
                expect(user, PENDING, "initial provider receives original pending message")
            expect(PREFIX_REPLY in wire(messages), True, "the completed native prefix is retained")
            expect(peer_marker in wire(messages), False, "peer workspace is absent from the pending request")
            tools = [row for row in messages if row["role"] == "tool"]
            if not tools:
                expect(provider_blocked.is_set(), False, "resumed provider must already have tool evidence")
                return tool_call(READ_ID, "read_file", {"path": "USER.md"})
            expect([row["tool_call_id"] for row in tools], [READ_ID], "exactly one original native tool ID")
            calls = [call for row in messages if row["role"] == "assistant" for call in row.get("tool_calls") or ()]
            expect([(call["id"], call["function"]["name"], json.loads(call["function"]["arguments"])) for call in calls],
                   [(READ_ID, "read_file", {"path": "USER.md"})], "exactly one original native assistant tool frame")
            result = tools[0]["content"]
            expect(source in result and replacement not in result, True, "tool value is the original source")
            results.append(result)
            expect(resuming, len(results) > 1, "only the replacement host uses the trusted continuation instruction")
            if len(results) == 1:
                provider_blocked.set()
                release_dead_host.wait(30)
                return None
            expect(result == results[0] and len(results) == 2, True, "cold result is identical and unrepeated")
            recovered.set()
            return completion(FINAL_REPLY)

        def post(page, endpoint, prompt):
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(prompt)
            with page.expect_response(endpoint + "/api/turns", timeout=45_000) as response:
                page.locator("#message").press("Enter")
            expect(response.value.status, 202, "browser request accepted")

        def state(endpoint):
            return actionbase_json(endpoint, "/api/state")

        def replace_workspace(endpoint, revision, text):
            actionbase_json(endpoint, "/api/workspace", method="PUT",
                            body={"revision": revision, "files": {"USER.md": text}})

        def main_public(through):
            if not self.actionbase:
                return state(self.main_url)["turns"]
            url = f"/agent-store/v1/conversations/{self.member}/turns?limit={through}&throughTurn={through}"
            return actionbase_json(self.base_url, url)["turns"]

        def prove_no_published_turn():
            if not self.actionbase:
                self.sql_expect_heads(1)
                return
            expect(self.end_offset(), 2, "only the completed prefix and peer turn are published")
            head = f"/agent-store/v1/conversations/{self.member}/head"
            expect(actionbase_json(self.base_url, head), {"throughTurn": 1}, "sealed checkpoint is not a public turn")
            expect(len(main_public(1)), 1, "public history contains only the completed prefix")

        worker_scope = self.worker(self.token, "inflight", batch_size=16) if self.actionbase else nullcontext((None, None))
        probe = observe_checkpoint(self.base_url) if self.actionbase else nullcontext((None, None))
        with (worker_scope as (worker, _), probe as (proxy, observed), unused_actionbase() as (unused, calls),
              model_fixture(respond) as (provider, requests), sync_playwright() as playwright):
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith("ACTIONBASE_DEMO_") and key not in (TOKEN_ENV, ADMISSION_ENV)}
            env.update({**provider, LEASE_ENV: self.external[LEASE_ENV]})
            if self.actionbase:
                env.update({TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission_token})
            else:
                env[DSN_ENV] = os.environ[DSN_ENV]
            upstream = proxy if self.actionbase else unused
            browser = playwright.chromium.launch(channel=self.browser_channel)
            try:
                with browser.new_context() as browser_context:
                    page = browser_context.new_page()
                    neighbor = browser_context.new_page()
                    server = self.process("before-crash", self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                    with server, self.host(upstream, env, "before") as owner:
                        page.goto(self.main_url + "/", wait_until="domcontentloaded")
                        post(page, self.main_url, PREFIX)
                        if self.actionbase:
                            self.wait_offset(1, worker)
                        neighbor.goto(self.peer_url + "/", wait_until="domcontentloaded")
                        replace_workspace(self.peer_url, 0, peer_marker)
                        post(neighbor, self.peer_url, PEER)
                        if self.actionbase:
                            self.wait_offset(2, worker)
                        replace_workspace(self.main_url, 0, source)
                        page.locator("#message").fill(PENDING)
                        with page.expect_request(self.main_url + "/api/turns") as started:
                            page.locator("#message").press("Enter")
                        interrupted = started.value.post_data_json
                        request_id = interrupted["requestId"]
                        expect(interrupted["throughTurn"], 1, "pending turn follows a completed checkpoint")
                        expect(provider_blocked.wait(20), True, "real managed read has returned before final model reply")
                        if self.actionbase:
                            saved = observed(request_id, "tool-checkpoint-save")
                            expect(len(saved), 1, "one private read checkpoint was durably saved")
                            tool_body, ack = saved[0]
                            expect(ack.get("status"), "saved", "durable tool checkpoint acknowledgment")
                            expect(source in wire(tool_body["state"]), True, "private checkpoint contains original value")
                            expect(len(observed(request_id, "claim")), 1, "original request acquired one grant")
                        else:
                            tool_body = self.sql_saved_checkpoint(request_id, source)
                        prove_no_published_turn()
                        expect(state(self.peer_url)["throughTurn"], 1, "peer remains independent while owner is held")
                        self.stop_owner(owner)
                        release_dead_host.set()
                        browser_expect(page.locator("[data-delivery=failed]")).to_contain_text("Send failed")
                        browser_expect(page.locator("#message")).to_have_value(PENDING)
                        if self.actionbase:
                            expect(self.cache("clear", member=self.member), 1, "drop the completed prefix's Redis stream")
                    server = self.process("after-crash", self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                    with server, self.host(upstream, env, "after"):
                        prove_no_published_turn()
                        replace_workspace(self.main_url, 1, replacement)
                        if self.actionbase:
                            stale = {key: tool_body[key] for key in ("requestId", "inputHash", "ownerToken")}
                            url = f"{self.base_url}/agent-store/internal/v1/admission/{self.member}"
                            headers = {"Authorization": f"Bearer {self.admission_token}",
                                       "X-Actionbase-Session": f"Bearer {self.session_token}"}
                            eventually("expired owner cannot read the saved checkpoint", lambda:
                                       request_json(url + "/tool-checkpoint-read", stale, headers=headers)[0] == 409)
                            expect(request_json(url + "/renew", stale, headers=headers)[0], 409, "expired owner cannot renew")
                        else:
                            self.sql_expired_checkpoint(request_id, tool_body)
                        with page.expect_response(self.main_url + "/api/turns", timeout=45_000) as resumed:
                            page.locator("#message").press("Enter")
                        expect(resumed.value.request.post_data_json, interrupted, "browser retries the original body, ID and cursor")
                        expect(resumed.value.status, 202, "successor completes original browser request")
                        if self.actionbase:
                            self.wait_offset(3, worker)
                        expect(recovered.is_set(), True, "fresh model received original tool result")
                        browser_expect(page.locator(".message-body")).to_have_text([PREFIX, PREFIX_REPLY, PENDING, FINAL_REPLY])
                        rows = main_public(2)
                        expect([row["turn"] for row in rows], [1, 2], "exactly one new logical turn")
                        expect(rows[-1]["payload"]["requestId"], request_id, "durable turn has original request ID")
                        if self.actionbase:
                            expect(self.end_offset(), 3, "the pending turn is never republished")
                            loaded = [receipt for _, receipt in observed(request_id, "tool-checkpoint-read") if "state" in receipt]
                            expect(len(loaded), 1, "fresh owner loads one saved checkpoint")
                            expect(loaded[0]["state"] == tool_body["state"], True, "fresh owner reads identical durable state")
                            expect(len(observed(request_id, "tool-checkpoint-save")), 1, "resume did not execute the tool again")
                        else:
                            self.sql_completed_checkpoint(request_id, rows[-1]["eventId"])
                        peer = state(self.peer_url)
                        expect(peer["throughTurn"], 1, "peer history never advances")
                        trace = page.request.get(self.main_url + "/api/trace?turn=2").json()
                        events = [event for turn in trace["turns"] for event in turn["events"]]
                        expect(any(event["action"] == "tool.call" for event in events), False,
                               "the fresh host records no native tool invocation")
                        expect(any(event["action"] == "Check native read checkpoint" and event["detail"].get("restored") is True
                                   for event in events), True, "the successor trace records safe recovery")
                        cache = self.cache("inspect", member=self.member) if self.actionbase else []
                        public = wire([rows, peer, trace, cache])
                        secrets = (source, replacement, peer_marker, self.session_token, self.admission_token,
                                   os.getenv(DSN_ENV), os.getenv("PGPASSWORD"))
                        expect(any(mark and mark in public for mark in secrets), False, "private state is absent from public data")
                        expect(actionbase_json(self.main_url, "/api/workspace"), {"revision": 2, "files": {"USER.md": replacement}},
                               "replacement survives cold continuation unchanged")
                        display = tuple(page.locator(".message-body").all_inner_texts())
                expect(len(requests), 5, "prefix, peer, initial tool request, lost final and recovered final")
                expect(calls, [], "the PostgreSQL-only host never contacts Actionbase")
            finally:
                release_dead_host.set()
                browser.close()
        print(f"Nanobot browser resumed one durable in-flight read on {self.backend} after SIGKILL and host restart.")
        return display


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29667)
    parser.add_argument("--demo-port", type=int, default=29668)
    parser.add_argument("--other-port", type=int, default=29669)
    parser.add_argument("--browser-channel")
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="actionbase")
    args = parser.parse_args()
    if len({args.store_port, args.demo_port, args.other_port}) != 3:
        parser.error("choose distinct test ports")
    if args.backend != "actionbase" and not os.getenv(DSN_ENV):
        parser.error(f"set {DSN_ENV} to an isolated PostgreSQL database")
    logs = Path(mkdtemp(prefix="agent-store-nanobot-inflight-"))
    print(f"Logs: {logs}", flush=True)
    displays = {}
    for backend in ("actionbase", "postgres") if args.backend == "both" else (args.backend,):
        folder = logs / backend
        folder.mkdir()
        displays[backend] = InflightBrowser(args, folder, backend).run_inflight()
    if args.backend == "both":
        expect(displays["actionbase"], displays["postgres"], "both backends show the same recovered browser conversation")


if __name__ == "__main__":
    main()
