#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify cold OpenClaw tool continuation on Actionbase and PostgreSQL."""

import argparse
from base64 import b64encode
from contextlib import contextmanager, nullcontext
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import token_hex
import signal
import subprocess
from tempfile import mkdtemp
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from copy import copy

from playwright.sync_api import sync_playwright

from backend_parity_browser import DSN_ENV, unused_actionbase
from cross_process_admission import ADMISSION_ENV
from heterogeneous_native_browser import FORMATS, HeterogeneousBrowser
from immutable_edge import expect
from kafka_relay import eventually
from native_nanobot_browser import TOKEN_ENV, completion, tool_call, wire
from nanobot_web import REPO
from stateless_workspace import model_fixture

RUNTIME = "openclaw"
FORMAT = "openclaw-2026.12.7-snapshot-v1"
TOOL = "demo__conversation_stats"
PROVIDER_ID = "cross-backend-openclaw-read"
NATIVE_ID = "call" + sha256(PROVIDER_ID.encode()).hexdigest()[:24]
FIRST_REPLY = "The native stats call completed."
COLD_REPLY = "The original native stats result was recovered."
LABELS = ("alpha", "beta")


class OpenClawBrowser(HeterogeneousBrowser):
    def __init__(self, args, logs, backend):
        super().__init__(args, logs)
        self.backend = backend
        self.actionbase = backend == "actionbase"

    @contextmanager
    def demo(self, phase, env, *, tenants=None):
        auth_path = self.logs / f"{self.demo_port}-{phase}.auth.json"
        accounts = tuple(tenants.values()) if tenants else (self.member,)
        with os.fdopen(os.open(auth_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
            json.dump({str(member): self.credentials[member] for member in accounts}, file)
        routes = [arg for alias, member in (tenants or {}).items() for arg in ("--tenant", f"{alias}={member}")]
        routes = routes or ["--member-id", str(self.member)]
        ready_url = f"{self.demo_url}/tenants/{next(iter(tenants))}/" if tenants else self.demo_url + "/"
        deps = [] if self.actionbase else ["--with", "psycopg[binary]==3.3.10"]
        command = ["uv", "run", "--no-env-file", *deps, "examples/nanobot_web.py", "--backend", self.backend,
                   "--base-url", self.origin, "--port", str(self.demo_port), "--tenant-auth-file", str(auth_path),
                   "--native-runtime", RUNTIME, "--runtime", f"{RUNTIME}={self.runner}", *routes]
        path = self.logs / f"{self.demo_port}-{phase}.log"
        try:
            with path.open("wb") as log:
                process = subprocess.Popen(command, cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True)
                try:
                    def ready():
                        if process.poll() is not None:
                            raise AssertionError(f"OpenClaw demo exited at startup, see {path}")
                        try:
                            with urlopen(ready_url, timeout=2) as response:
                                return response.status == 200
                        except HTTPError as error:
                            return error.code == 401
                        except (URLError, TimeoutError):
                            return False

                    eventually("native OpenClaw host startup", ready)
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

    def read_private(self, client, row):
        if self.actionbase:
            self.checkpoint(client, row, RUNTIME, 401, authorized=False)
            return self.checkpoint(client, row, RUNTIME, 200)
        import psycopg

        with psycopg.connect(os.environ[DSN_ENV]) as database:
            record = database.execute(
                "SELECT c.runtime,c.format,c.state,c.digest FROM agent_demo.checkpoints AS c "
                "JOIN agent_demo.turns AS t USING (member_id,event_id) "
                "WHERE c.member_id=%s AND c.event_id=%s AND t.turn=%s",
                (client.member, row["eventId"], row["turn"]),
            ).fetchone()
        assert record is not None, "private SQL checkpoint missing"
        runtime, format_name, state, digest = record
        expect((runtime, format_name), (RUNTIME, FORMAT), "private checkpoint SQL type")
        expect(sha256(state).digest() == digest, True, "private checkpoint integrity")
        return json.loads(state)

    def run_openclaw(self, *, shared):
        first = {alias: f"Use the native stats tool for {alias}." for alias in LABELS}
        follow = {alias: f"Recover the original native stats evidence for {alias}." for alias in LABELS}
        arguments = {alias: {"last_n": number} for number, alias in enumerate(LABELS, start=1)}
        request_ids = (token_hex(16), token_hex(16))
        saved_results = {}
        displays = {}
        offset = 0

        def historical(messages, alias):
            calls = [call for row in messages for call in row.get("tool_calls") or ()]
            results = [row for row in messages if row["role"] == "tool"]
            expect([(call["id"], call["function"]["name"], json.loads(call["function"]["arguments"])) for call in calls],
                   [(NATIVE_ID, TOOL, arguments[alias])], "exactly one original native assistant call")
            expect([row["tool_call_id"] for row in results], [NATIVE_ID], "exactly one original native tool result")
            return results[0]["content"]

        def respond(request):
            rows = request["messages"]
            user = next(row["content"] for row in reversed(rows) if row["role"] == "user")
            alias = next(alias for alias in LABELS if user in (first[alias], follow[alias]))
            foreign = next(other for other in LABELS if other != alias)
            expect(first[foreign] in wire(rows) or follow[foreign] in wire(rows), False, "foreign display history does not reach model")
            names = [entry["function"]["name"] for entry in request.get("tools") or ()]
            if user == follow[alias]:
                expect(historical(rows, alias) == saved_results[alias], True, "cold provider receives exact original MCP result")
                expect(names, [TOOL], "only read-only stats remain available on a resumed turn")
                return completion(COLD_REPLY)
            if any(row["role"] == "tool" for row in rows):
                result = historical(rows, alias)
                expect(names, [], "tool-bearing turn ends without exposing another invocation")
                expect(all(token in result for token in ("turns", "userMessages", "assistantMessages")), True,
                       "the actual read-only MCP returned its conversation statistics")
                saved_results[alias] = result
                return completion(FIRST_REPLY)
            expect(names, [TOOL], "the sole advertised native capability is read-only stats")
            return tool_call(PROVIDER_ID, TOOL, arguments[alias])

        if self.actionbase:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        worker_scope = self.worker(self.token, "openclaw", batch_size=16) if self.actionbase else nullcontext((None, None))
        labels = LABELS if shared else LABELS[:1]
        with worker_scope as (worker, _), unused_actionbase() as (unused, unexpected), model_fixture(respond) as (provider, requests), sync_playwright() as playwright:
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith("ACTIONBASE_DEMO_") and key not in (TOKEN_ENV, ADMISSION_ENV)}
            env.update(provider, HOME=str(self.home), TMPDIR=str(self.scratch),
                       UV_CACHE_DIR=subprocess.check_output(["uv", "cache", "dir"], text=True).strip())
            if self.actionbase:
                env.update({TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission_token})
            else:
                env[DSN_ENV] = os.environ[DSN_ENV]
            self.origin = self.base_url if self.actionbase else unused
            runtime_browser = playwright.chromium
            for step, phase in enumerate(("initial", "cold")):
                process = self.process(phase, self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                with process, self.demo(phase, env, tenants={"alpha": self.member, "beta": self.peer.member} if shared else None):
                    browser = runtime_browser.launch(channel=self.browser_channel)
                    try:
                        for alias, member in zip(labels, (self.member, self.peer.member)):
                            client = copy(self)
                            client.member = member
                            client.demo_url = f"{self.demo_url}/tenants/{alias}" if shared else self.demo_url
                            if shared:
                                peer_member = self.peer.member if member == self.member else self.member
                                peer = self.credentials[peer_member]
                                encoded = b64encode(f"{peer['username']}:{peer['password']}".encode()).decode()
                                foreign = playwright.request.new_context(extra_http_headers={"Authorization": f"Basic {encoded}"})
                                try:
                                    expect(foreign.get(client.demo_url + "/api/state").status, 403, "peer credentials do not read this session")
                                finally:
                                    foreign.dispose()
                            with browser.new_context(http_credentials=self.credentials[member]) as context:
                                values = list(bytes.fromhex(request_ids[step]))
                                context.add_init_script(f"""
                                    const random = crypto.getRandomValues.bind(crypto);
                                    crypto.getRandomValues = (array) => {{
                                      if (array instanceof Uint8Array && array.length === 16) {{
                                        array.set({values});
                                        return array;
                                      }}
                                      return random(array);
                                    }};
                                """)
                                page = context.new_page()
                                page.goto(client.demo_url + "/", wait_until="domcontentloaded")
                                client.transcript(page, (first[alias], FIRST_REPLY) if step else ())
                                page.locator("#provider").select_option("live")
                                page.locator("#message").fill((first, follow)[step][alias])
                                with page.expect_response(client.demo_url + "/api/turns", timeout=50_000) as event:
                                    page.locator("#message").press("Enter")
                                expect(event.value.status, 202, "native OpenClaw completed HTTP turn")
                                offset += 1
                                if self.actionbase:
                                    self.wait_offset(offset, worker)
                                display = (first[alias], FIRST_REPLY) if not step else (first[alias], FIRST_REPLY, follow[alias], COLD_REPLY)
                                client.transcript(page, display)
                                state = page.request.get(client.demo_url + "/api/state").json()
                                if not self.actionbase:
                                    expect(state["backend"], "postgres", "session is owned by PostgreSQL")
                                rows = state["turns"]
                                expect([row["payload"]["requestId"] for row in rows], list(request_ids[:step + 1]),
                                       "the same per-phase ID is independently scoped")
                                expect([row["payload"]["runtime"] for row in rows], [RUNTIME] * (step + 1), "fixed OpenClaw native route")
                                private = self.read_private(client, rows[-1])
                                expect(private["format"], FORMAT, "typed native full snapshot")
                                result = [entry["message"] for entry in private["entries"]
                                          if entry.get("message", {}).get("role") == "toolResult"]
                                expect([row["toolCallId"] for row in result], [NATIVE_ID], "one historical tool result in durable snapshot")
                                expect("\n".join(block["text"] for block in result[0]["content"]) == saved_results[alias],
                                       True, "durable checkpoint retains exact provider tool-result text")
                                trace = page.request.get(client.demo_url + f"/api/trace?turn={step + 1}").json()
                                events = [event for turn in trace["turns"] for event in turn["events"]]
                                expect(sum(event.get("action") == "tool.call" for event in events), 0 if step else 1,
                                       "only the initial turn invokes the native read-only MCP")
                                expect(NATIVE_ID in wire(state) or '"toolResult"' in wire(state), False, "display response omits private tool history")
                                public = wire([state, trace])
                                expect(any(secret and secret in public for secret in (self.session_token, self.admission_token,
                                                                                      os.getenv(DSN_ENV), os.getenv("PGPASSWORD"))),
                                       False, "public data and traces do not expose backend credentials")
                                displays[alias] = tuple(page.locator(".message-body").all_inner_texts())
                                if self.actionbase and not step:
                                    expect(self.cache("clear", member=member), 1, "clear the scoped hot stream before cold host")
                    finally:
                        browser.close()
            expect(len(requests), 3 * len(labels), "one initial tool exchange and a one-request cold continuation per member")
            expect(unexpected, [], "PostgreSQL does not call the unusable Actionbase origin")
            if self.actionbase:
                expect(self.end_offset(), offset, "only accepted turns append to Kafka")
        return displays


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--runner", required=True, type=Path, help="Pinned detached OpenClaw native launcher")
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29657)
    parser.add_argument("--demo-port", type=int, default=29658)
    parser.add_argument("--peer-port", type=int, default=29659)
    parser.add_argument("--browser-channel")
    parser.add_argument("--layout", choices=("shared", "standalone", "both"), default="shared")
    args = parser.parse_args()
    if not os.getenv(DSN_ENV):
        parser.error(f"set {DSN_ENV} to an isolated PostgreSQL database")
    if not os.access(args.runner, os.X_OK) or not os.access(args.server, os.X_OK):
        parser.error("supply executable Agent Store and OpenClaw launchers")
    FORMATS[RUNTIME] = FORMAT
    logs = Path(mkdtemp(prefix="agent-store-openclaw-native-browser-"))
    print(f"Logs: {logs}", flush=True)
    output = {}
    for layout in ("shared", "standalone") if args.layout == "both" else (args.layout,):
        for backend in ("actionbase", "postgres"):
            directory = logs / f"{layout}-{backend}"
            directory.mkdir()
            output[layout, backend] = OpenClawBrowser(args, directory, backend).run_openclaw(shared=layout == "shared")
        expect(output[layout, "actionbase"], output[layout, "postgres"], "both backends display identical OpenClaw dialogue")
    if args.layout == "both":
        expect(output["standalone", "actionbase"]["alpha"], output["shared", "actionbase"]["alpha"],
               "standalone and shared display the same OpenClaw dialogue")
    print(f"Native OpenClaw Browser parity passed on Actionbase and PostgreSQL ({args.layout}).")


if __name__ == "__main__":
    main()
