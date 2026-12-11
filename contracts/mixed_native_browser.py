#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Exercise one member's native Nanobot → PicoClaw → Nanobot → PicoClaw conversation."""

import argparse
from base64 import b64encode
from contextlib import contextmanager, nullcontext
from copy import copy
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import token_hex
import signal
import subprocess
from tempfile import mkdtemp
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from unittest.mock import patch

import psycopg
from playwright.sync_api import sync_playwright

from backend_parity_browser import DSN_ENV, unused_actionbase
from cross_process_admission import ADMISSION_ENV
from heterogeneous_native_browser import FORMATS, HeterogeneousBrowser
from immutable_edge import expect
from kafka_relay import eventually
from native_nanobot_browser import TOKEN_ENV, completion, tool_call, wire
from native_picoclaw_browser import native_evidence
from nanobot_web import REPO
from stateless_workspace import model_fixture

NANO_INITIAL = "Nanobot, open the profile with your native read tool."
PICO_INITIAL = "PicoClaw, inspect the replacement profile with your native read tool."
NANO_RETURN = "Nanobot, continue from your original tool evidence."
PICO_RETURN = "PicoClaw, continue from your original tool evidence."
PEER_INITIAL = "Read the isolated neighbor profile."
INITIAL_REPLIES = {
    NANO_INITIAL: "Nanobot read the first profile.",
    PICO_INITIAL: "PicoClaw read the replacement profile.",
    PEER_INITIAL: "The neighbor profile was read.",
}
RETURN_REPLIES = {
    NANO_RETURN: "Nanobot recovered its exact prior tool result.",
    PICO_RETURN: "PicoClaw recovered its exact prior tool result.",
}


class MixedNativeBrowser(HeterogeneousBrowser):
    def __init__(self, args, logs, backend):
        super().__init__(args, logs)
        self.baseline_only = args.baseline_only
        self.backend = backend
        self.actionbase = backend == "actionbase"
        self.alpha = copy(self)
        self.alpha.demo_url += "/tenants/alpha"
        self.beta = copy(self.peer)
        self.beta.demo_url = self.demo_url + "/tenants/beta"

    @contextmanager
    def host(self, name, env, mixed, base_url):
        log_path = self.logs / f"host-{name}.log"
        auth_path = log_path.with_suffix(".credentials")
        with os.fdopen(os.open(auth_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump({str(member): value for member, value in self.credentials.items()}, stream)
        dependencies = [] if self.actionbase else ["--with", "psycopg[binary]==3.3.10"]
        command = ["uv", "run", "--no-env-file", *dependencies, "examples/nanobot_web.py",
                   "--backend", self.backend, "--base-url", base_url,
                   "--port", str(self.demo_port), "--tenant", f"alpha={self.member}",
                   "--tenant", f"beta={self.peer.member}", "--tenant-auth-file", str(auth_path),
                   "--runtime", f"picoclaw={self.runner}",
                   *(["--mixed-native"] if mixed else ["--native-runtime", "nanobot"])]
        try:
            with log_path.open("wb") as output:
                process = subprocess.Popen(command, cwd=REPO, env=env,
                                           stdout=output, stderr=output, start_new_session=True)
                try:
                    def ready():
                        if process.poll() is not None:
                            raise AssertionError(f"demo failed at startup, see {log_path}")
                        try:
                            with urlopen(self.alpha.demo_url + "/", timeout=2) as response:
                                return response.status == 200
                        except HTTPError as error:
                            return error.code == 401
                        except (URLError, TimeoutError):
                            return False

                    eventually("mixed native demo startup", ready)
                    yield
                finally:
                    if process.poll() is None:
                        os.killpg(process.pid, signal.SIGTERM)
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait()
        finally:
            auth_path.unlink()

    def submit(self, page, client, prompt, runtime):
        page.locator("#runtime").select_option(runtime)
        page.locator("#provider").select_option("live")
        composer = page.locator("#message")
        composer.fill(prompt)
        with page.expect_response(client.demo_url + "/api/turns", timeout=60_000) as exchange:
            composer.press("Enter")
        response = exchange.value
        expect(response.status, 202, f"{runtime} browser submit ({response.json().get('message', '')})")

    def reject_peer(self, playwright, client, other):
        credentials = self.credentials[other.member]
        authorization = b64encode(f"{credentials['username']}:{credentials['password']}".encode()).decode()
        peer = playwright.request.new_context(extra_http_headers={"Authorization": "Basic " + authorization})
        try:
            expect(peer.get(client.demo_url + "/api/state").status, 403, "peer credentials do not resolve this member")
        finally:
            peer.dispose()

    def workspace(self, client, snapshot=None):
        credential = self.credentials[client.member]
        encoded = b64encode(f"{credential['username']}:{credential['password']}".encode()).decode()
        request = Request(client.demo_url + "/api/workspace", method="GET" if snapshot is None else "PUT",
                          headers={"Authorization": f"Basic {encoded}", "Content-Type": "application/json"},
                          data=None if snapshot is None else wire(snapshot).encode("utf-8"))
        with urlopen(request, timeout=15) as response:
            return json.load(response)

    def private_checkpoint(self, page, client, runtime, through):
        other_member = self.peer.member if client.member == self.member else self.member
        if self.actionbase:
            rows = self.rows(client, through)
            current = rows[-1]
            state = self.checkpoint(client, current, runtime, 200)
            self.checkpoint(client, current, runtime, 401, authorized=False)
            self.checkpoint(client, current, runtime, 409, member=other_member)
            opposite = "picoclaw" if runtime == "nanobot" else "nanobot"
            self.checkpoint(client, current, opposite, 409)
            return rows, state
        response = page.request.get(client.demo_url + "/api/state")
        expect(response.status, 200, "authenticated PostgreSQL display")
        public = response.json()
        expect(public.get("backend"), "postgres", "host uses PostgreSQL")
        rows = public["turns"]
        expect(len(rows), through, "public PostgreSQL window count")
        current = rows[-1]
        with psycopg.connect(os.environ[DSN_ENV]) as conn:
            records = conn.execute(
                "SELECT t.member_id,t.turn,c.runtime,c.format,c.state,c.digest "
                "FROM agent_demo.checkpoints AS c JOIN agent_demo.turns AS t USING (member_id,event_id) "
                "WHERE c.event_id=%s AND t.member_id IN (%s,%s)",
                (current["eventId"], client.member, other_member),
            ).fetchall()
        expect(len(records), 1, "same event resolves to exactly one scoped private SQL row")
        member, turn, stored_runtime, format_name, state, digest = records[0]
        expect((member, turn, stored_runtime, format_name),
               (client.member, through, runtime, FORMATS[runtime]), "SQL event/member/runtime/format provenance")
        expect(sha256(state).digest() == digest, True, "private PostgreSQL checkpoint integrity")
        return rows, json.loads(state)

    def accepted(self, offset, worker):
        if self.actionbase:
            self.wait_offset(offset, worker)

    def clear_history_cache(self, member):
        if self.actionbase:
            expect(self.cache("clear", member=member), 1, "remove only the fixture member's hot stream")

    def run(self):
        facts = {prompt: f"native-fixture-{token_hex(12)}" for prompt in INITIAL_REPLIES}
        call_ids = {prompt: "native-mixed-" + token_hex(8) for prompt in INITIAL_REPLIES}
        results = {}
        runtime_for = {NANO_INITIAL: "nanobot", PICO_INITIAL: "picoclaw", PEER_INITIAL: "nanobot"}
        if self.actionbase:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")

        def restored(messages, original):
            name = "mcp_demo_read_file" if runtime_for[original] == "picoclaw" else "read_file"
            native_evidence(messages, facts[original], results[original], name=name, identity=call_ids[original])
            for unrelated, fact in facts.items():
                if unrelated != original:
                    expect(fact in wire(messages), False, "private context must stay within its runtime and member")

        def exact_gap(messages, pairs):
            timeline = [(row["role"], row.get("content")) for row in messages if row["role"] in ("user", "assistant")]
            positions = []
            for prompt, reply in pairs:
                for pair in (("user", prompt), ("assistant", reply)):
                    expect(timeline.count(pair), 1, "foreign display message appears exactly once in model input")
                    positions.append(timeline.index(pair))
            expect(positions, sorted(positions), "foreign display history reaches the model in order")

        def respond(request):
            messages = request["messages"]
            latest = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if latest in INITIAL_REPLIES:
                if latest == PICO_INITIAL:
                    exact_gap(messages, [(NANO_INITIAL, INITIAL_REPLIES[NANO_INITIAL])])
                    expect(facts[NANO_INITIAL] in wire(messages), False, "first PicoClaw turn has only Nanobot display")
                if latest == PEER_INITIAL:
                    expect(NANO_INITIAL in wire(messages), False, "second member has no first-member transcript")
                tool = next((row for row in messages if row["role"] == "tool" and row.get("tool_call_id") == call_ids[latest]), None)
                if not tool:
                    return tool_call(call_ids[latest], "read_file", {"path": "USER.md"})
                expect(facts[latest] in tool["content"], True, "native tool reads its source before removal")
                results[latest] = tool["content"]
                return completion(INITIAL_REPLIES[latest])
            if latest == NANO_RETURN:
                restored(messages, NANO_INITIAL)
                exact_gap(messages, [(PICO_INITIAL, INITIAL_REPLIES[PICO_INITIAL])])
                return completion(RETURN_REPLIES[latest])
            if latest == PICO_RETURN:
                restored(messages, PICO_INITIAL)
                exact_gap(messages, [(NANO_INITIAL, INITIAL_REPLIES[NANO_INITIAL]),
                                     (NANO_RETURN, RETURN_REPLIES[NANO_RETURN])])
                return completion(RETURN_REPLIES[latest])
            raise AssertionError("unexpected turn reached the local provider")

        phases = ((NANO_INITIAL, "nanobot", INITIAL_REPLIES[NANO_INITIAL]),
                  (PICO_INITIAL, "picoclaw", INITIAL_REPLIES[PICO_INITIAL]),
                  (NANO_RETURN, "nanobot", RETURN_REPLIES[NANO_RETURN]),
                  (PICO_RETURN, "picoclaw", RETURN_REPLIES[PICO_RETURN]))
        offset = 0
        transcript = []
        work = self.worker(self.token, "mixed", batch_size=16) if self.actionbase else nullcontext((None, None))
        with work as (worker, _), model_fixture(respond) as (provider, requests), \
                unused_actionbase() as (unused, unexpected_calls), sync_playwright() as playwright:
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith("ACTIONBASE_DEMO_") and key not in (TOKEN_ENV, ADMISSION_ENV)}
            env.update(provider, HOME=str(self.home), TMPDIR=str(self.scratch),
                       UV_CACHE_DIR=subprocess.check_output(["uv", "cache", "dir"], text=True).strip())
            if self.actionbase:
                env.update({TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission_token})
            else:
                env[DSN_ENV] = os.environ[DSN_ENV]
            active_phases = phases[:1] if self.baseline_only else phases
            for turn, (prompt, runtime, reply) in enumerate(active_phases, 1):
                api_server = self.process(f"api-{turn}", self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                with api_server, self.host(f"turn-{turn}", env, turn > 1, self.base_url if self.actionbase else unused):
                    profile = self.workspace(self.alpha)
                    if turn <= 2:
                        profile = self.workspace(self.alpha, {"revision": profile["revision"], "files": {"USER.md": facts[prompt] + "\n"}})
                    else:
                        expect(profile["files"], {}, "cold continuation cannot reread either source")
                    browser = playwright.chromium.launch(channel=self.browser_channel)
                    try:
                        with browser.new_context(http_credentials=self.credentials[self.member]) as context:
                            page = context.new_page()
                            page.goto(self.alpha.demo_url + "/", wait_until="domcontentloaded")
                            self.alpha.transcript(page, transcript)
                            self.reject_peer(playwright, self.alpha, self.beta)
                            requests_before = len(requests)
                            self.submit(page, self.alpha, prompt, runtime)
                            expect(len(requests) - requests_before, 2 if turn <= 2 else 1,
                                   "cold continuation needs no fresh native tool call")
                            offset += 1
                            self.accepted(offset, worker)
                            transcript.extend((prompt, reply))
                            self.alpha.transcript(page, transcript)
                            rows, state = self.private_checkpoint(page, self.alpha, runtime, turn)
                            expect([row["payload"]["runtime"] for row in rows],
                                   [phase[1] for phase in phases[:turn]], "one member owns the mixed runtime chronology")
                            if turn <= 2 or runtime == "picoclaw":
                                restored(state["messages"], prompt if turn <= 2 else PICO_INITIAL)
                            if turn <= 2:
                                self.workspace(self.alpha, {"revision": profile["revision"], "files": {}})
                            if turn == 1:
                                before = len(requests)
                                response = page.request.post(self.alpha.demo_url + "/api/turns", data={
                                    "runtime": "picoclaw", "provider": "live", "message": "Baseline must refuse a switch.",
                                    "throughTurn": 1, "requestId": token_hex(16),
                                })
                                expect(response.status, 409, "single-runtime baseline refuses a same-member switch")
                                expect(len(requests), before, "baseline rejection reaches no provider")
                                if self.actionbase:
                                    expect(self.end_offset(), offset, "baseline rejection appends no events")
                            api = [page.request.get(self.alpha.demo_url + path) for path in ("/api/state", "/api/trace")]
                            expect([response.status for response in api], [200, 200], "public display surfaces are available")
                            cache = self.cache("inspect", member=self.member) if self.actionbase else []
                            public = wire([rows, *[response.json() for response in api], cache])
                            for marker in (*facts.values(), self.session_token, self.admission_token, os.getenv(DSN_ENV), os.getenv("PGPASSWORD")):
                                if marker:
                                    expect(marker in public, False, "public/browser/cache surfaces omit private data")
                                    expect(marker in page.locator("body").inner_text(), False, "private marker is absent from display")
                            display = tuple(page.locator(".message-body").all_inner_texts())
                            for marker in call_ids.values():
                                expect(marker in wire([rows, api[0].json(), cache]), False, "display rows omit native call identity")

                        if turn == 1:
                            self.workspace(self.beta, {"revision": 0, "files": {"USER.md": facts[PEER_INITIAL] + "\n"}})
                            with browser.new_context(http_credentials=self.credentials[self.peer.member]) as context:
                                page = context.new_page()
                                page.goto(self.beta.demo_url + "/", wait_until="domcontentloaded")
                                self.beta.transcript(page, [])
                                self.submit(page, self.beta, PEER_INITIAL, "nanobot")
                                offset += 1
                                self.accepted(offset, worker)
                                self.beta.transcript(page, (PEER_INITIAL, INITIAL_REPLIES[PEER_INITIAL]))
                                self.private_checkpoint(page, self.beta, "nanobot", 1)
                                self.workspace(self.beta, {"revision": 1, "files": {}})
                            self.clear_history_cache(self.peer.member)
                        elif turn == 4:
                            with browser.new_context(http_credentials=self.credentials[self.peer.member]) as context:
                                page = context.new_page()
                                page.goto(self.beta.demo_url + "/", wait_until="domcontentloaded")
                                self.beta.transcript(page, (PEER_INITIAL, INITIAL_REPLIES[PEER_INITIAL]))
                                self.reject_peer(playwright, self.beta, self.alpha)
                    finally:
                        browser.close()
                    self.clear_history_cache(self.member)
            if self.actionbase:
                expect(self.end_offset(), len(active_phases) + 1, "each browser acceptance yields exactly one event")
            expect(unexpected_calls, [], "PostgreSQL mixed mode never contacts the unusable Actionbase origin")
        for log in (*self.logs.glob("*.log"), self.logs / "trace.jsonl"):
            if log.exists():
                expect(any(fact in log.read_text() for fact in facts.values()), False, "private facts never appear in logs")
        for folder in (self.home, self.scratch):
            expect([file for file in folder.rglob("*") if file.is_file() and file.suffix != ".lock"],
                   [], "runtime processes retain no local session files")
        if self.baseline_only:
            print("Single-runtime baseline refused the same-member switch before model or Kafka.")
        else:
            print(f"Same-member native browser switching passed on {self.backend} with cold restarts.")
        return display


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--runner", required=True, type=Path)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29536)
    parser.add_argument("--demo-port", type=int, default=29537)
    parser.add_argument("--peer-port", type=int, default=29538)
    parser.add_argument("--browser-channel")
    parser.add_argument("--baseline-only", action="store_true", help="Prove rejection before enabling mixed mode")
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="actionbase")
    args = parser.parse_args()
    if len({args.store_port, args.demo_port, args.peer_port}) != 3:
        parser.error("use distinct loopback ports")
    if args.backend != "actionbase" and not os.getenv(DSN_ENV):
        parser.error(f"set {DSN_ENV} to the isolated PostgreSQL database")
    logs = Path(mkdtemp(prefix="agent-store-mixed-native-browser-"))
    print(f"Logs: {logs}", flush=True)
    displays = {}
    for backend in ("actionbase", "postgres") if args.backend == "both" else (args.backend,):
        folder = logs / backend
        folder.mkdir()
        with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(folder / "trace.jsonl")}):
            displays[backend] = MixedNativeBrowser(args, folder, backend).run()
    if args.backend == "both":
        expect(displays["actionbase"], displays["postgres"], "both display the same mixed native transcript")


if __name__ == "__main__":
    main()
