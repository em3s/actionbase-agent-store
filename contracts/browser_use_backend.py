#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Run the same cold Browser Use catalog workflow on Actionbase and PostgreSQL."""

import argparse
from base64 import b64encode
from contextlib import contextmanager, nullcontext
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe
import signal
import subprocess
import sys
from tempfile import mkdtemp
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg
from playwright.sync_api import expect as browser_expect, sync_playwright

from backend_parity_browser import ACCOUNTS, DSN_ENV, BackendBrowser, unused_actionbase
from cross_process_admission import ADMISSION_ENV
from immutable_edge import expect
from kafka_relay import eventually
from nanobot_web import REPO
from native_nanobot_browser import TOKEN_ENV, wire
from stateless_workspace import actionbase_json

sys.path.insert(0, str(REPO / "examples"))
from browser_use_runtime import CATALOG_TEXT, DETAILS_TEXT, FORMAT, validate_snapshot

RUNTIME = "browser-use"
PROMPTS = ("Open the synthetic catalog.", "Continue to the selected item details.")
REPLIES = (CATALOG_TEXT, DETAILS_TEXT)
STAGES = ("catalog", "details")


class BrowserUseBackend(BackendBrowser):
    def __init__(self, args, logs):
        super().__init__(args, logs)
        self.pinned_python = args.browser_use_python.absolute()
        self.session_token = token_urlsafe(32)
        self.external[TOKEN_ENV] = self.session_token

    @contextmanager
    def hosted(self, backend, base_url, phase, accounts, *, shared):
        port = self.ports[accounts[0]]
        origin = f"http://127.0.0.1:{port}"
        urls = {name: f"{origin}/tenants/{name}" if shared else origin for name in accounts}
        auth_path = self.logs / f"{phase}.auth.json"
        with os.fdopen(os.open(auth_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
            json.dump({str(self.members[name]): self.credentials[name] for name in accounts}, stream)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("ACTIONBASE_DEMO_") and key not in (TOKEN_ENV, ADMISSION_ENV)}
        if backend == "postgres":
            env[DSN_ENV] = os.environ[DSN_ENV]
        else:
            env.update({TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission})
        deps = ["--with", "psycopg[binary]==3.3.10"] if backend == "postgres" else []
        cmd = ["uv", "run", "--no-env-file", *deps, "examples/nanobot_web.py", "--backend", backend,
               "--base-url", base_url, "--port", str(port), "--tenant-auth-file", str(auth_path),
               "--native-runtime", RUNTIME, "--browser-use-python", str(self.pinned_python)]
        if shared:
            cmd.extend(arg for name in accounts for arg in ("--tenant", f"{name}={self.members[name]}"))
        else:
            cmd.extend(("--member-id", str(self.members[accounts[0]])))
        try:
            with (self.logs / f"{phase}-demo.log").open("wb") as log:
                child = subprocess.Popen(cmd, cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True)
                try:
                    def ready():
                        if child.poll() is not None:
                            raise AssertionError(f"{backend} Browser Use exited during startup; see {self.logs}")
                        try:
                            with urlopen(urls[accounts[0]] + "/", timeout=2) as response:
                                return response.status == 200
                        except HTTPError as error:
                            return error.code == 401
                        except (URLError, TimeoutError):
                            return False

                    eventually("Browser Use host startup", ready)
                    yield urls
                finally:
                    if child.poll() is None:
                        os.killpg(child.pid, signal.SIGTERM)
                        try:
                            child.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            os.killpg(child.pid, signal.SIGKILL)
                            child.wait()
        finally:
            auth_path.unlink()

    def private(self, backend, name, row):
        member = self.members[name]
        if backend == "postgres":
            with psycopg.connect(os.environ[DSN_ENV]) as connection:
                saved = connection.execute(
                    "SELECT c.runtime, c.format, c.state, c.digest FROM agent_demo.checkpoints AS c "
                    "JOIN agent_demo.turns AS t USING (member_id, event_id) "
                    "WHERE c.member_id=%s AND c.event_id=%s AND t.turn=%s",
                    (member, row["eventId"], row["turn"]),
                ).fetchone()
            assert saved is not None, "durable SQL checkpoint is absent"
            runtime, format_name, state_bytes, digest = saved
            expect((runtime, format_name), (RUNTIME, FORMAT), "SQL checkpoint codec and runtime")
            expect(sha256(state_bytes).digest() == digest, True, "stored SQL checkpoint integrity")
            state = json.loads(state_bytes)
        else:
            query = urlencode({"runtime": RUNTIME, "format": FORMAT, "throughTurn": row["turn"],
                               "eventId": row["eventId"]})
            endpoint = f"{self.base_url}/agent-store/internal/v1/sessions/{member}/checkpoint?{query}"
            try:
                with urlopen(endpoint, timeout=3):
                    raise AssertionError("checkpoint was visible without host credentials")
            except HTTPError as error:
                expect(error.code, 401, "private checkpoint requires host credentials")
                error.close()
            request = Request(endpoint, headers={"Authorization": f"Bearer {self.session_token}"})
            with urlopen(request, timeout=10) as response:
                saved = json.load(response)
            expect((saved["eventId"], saved["format"]), (row["eventId"], FORMAT), "stored Actionbase provenance")
            state = saved["state"]
        validate_snapshot(state)
        return state

    def run(self, backend, *, shared):
        accounts = ACCOUNTS if shared else ACCOUNTS[:1]
        cold = backend == "actionbase"
        ids = [token_hex(16), token_hex(16)]
        displays, snapshots, selected = {}, {}, {}
        offset = 0
        if cold:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        work = self.worker(self.token, backend, batch_size=16) if cold else nullcontext((None, None))
        with work as (worker, _), unused_actionbase() as (unused, calls), sync_playwright() as playwright:
            browser = playwright.chromium.launch(channel=self.browser_channel)
            try:
                for step, stage in enumerate(STAGES):
                    phase = f"{step + 1}-{stage}"
                    server = self.process(phase, self.initial_group, extra_env=self.external) if cold else nullcontext()
                    with server, self.hosted(backend, self.base_url if cold else unused, phase, accounts, shared=shared) as urls:
                        for name in accounts:
                            url = urls[name]
                            other = next(account for account in ACCOUNTS if account != name)
                            if shared:
                                credential = self.credentials[other]
                                encoded = b64encode(f"{credential['username']}:{credential['password']}".encode()).decode()
                                foreign = playwright.request.new_context(extra_http_headers={"Authorization": f"Basic {encoded}"})
                                try:
                                    expect(foreign.get(url + "/api/state").status, 403, "peer cannot see workflow state")
                                    expect(foreign.post(url + "/api/turns", data={"message": PROMPTS[step], "throughTurn": step}).status,
                                           403, "peer cannot advance workflow")
                                finally:
                                    foreign.dispose()
                            with browser.new_context(http_credentials=self.credentials[name]) as context:
                                random_bytes = list(bytes.fromhex(ids[step]))
                                context.add_init_script(f"""
                                    const random = crypto.getRandomValues.bind(crypto);
                                    crypto.getRandomValues = (value) => {{
                                      if (value instanceof Uint8Array && value.length === 16) {{
                                        value.set({random_bytes});
                                        return value;
                                      }}
                                      return random(value);
                                    }};
                                """)
                                page = context.new_page()
                                page.goto(url + "/", wait_until="domcontentloaded")
                                browser_expect(page.locator("#member")).to_have_text(f"Member {self.members[name]}")
                                state_path = url + "/api/state"
                                initial = page.request.get(state_path).json()
                                expect(initial["throughTurn"], step, "workflow cursor before submitting")
                                workspace = page.request.get(url + "/api/workspace")
                                expect(workspace.json(), {"revision": 0, "files": {}}, "workflow leaves managed workspace empty")
                                if step:
                                    browser_expect(page.locator(".message-body")).to_have_text([PROMPTS[0], REPLIES[0]])
                                    expect(self.private(backend, name, initial["turns"][0]) == snapshots[name], True,
                                           "pre-restart checkpoint is intact before running new worker")
                                invalid = page.request.post(url + "/api/turns", data={
                                    "message": PROMPTS[1 - step], "runtime": RUNTIME, "provider": "demo",
                                    "throughTurn": step, "requestId": token_hex(16),
                                })
                                expect(invalid.status, 400, "out-of-order synthetic prompt is rejected")
                                page.locator("#message").fill(PROMPTS[step])
                                with page.expect_response(url + "/api/turns", timeout=75_000) as accepted:
                                    page.locator("#message").press("Enter")
                                response = accepted.value
                                expect(response.status, 202, "Browser Use task accepted")
                                offset += 1
                                if cold:
                                    eventually("worker durably commits Browser Use turn", lambda: self.committed(self.initial_group) == offset)
                                expected = [text for pair in zip(PROMPTS[:step + 1], REPLIES[:step + 1], strict=True) for text in pair]
                                browser_expect(page.locator(".message-body")).to_have_text(expected, timeout=45_000)
                                current = page.request.get(state_path).json()
                                expect([row["payload"]["requestId"] for row in current["turns"]], ids[:step + 1],
                                       "same request IDs are isolated by member")
                                turn = current["turns"][-1]
                                expect(turn["payload"]["runtime"], RUNTIME, "display event names actual runtime")
                                snapshot = self.private(backend, name, turn)
                                expect(snapshot["task"]["stage"], stage, "private checkpoint contains completed stage")
                                item = snapshot["storage"]["selectedItem"]
                                if step == 0:
                                    snapshots[name], selected[name] = snapshot, item
                                else:
                                    expect(item == selected[name], True, "fresh worker resumed the exact private selection")
                                if other in selected:
                                    expect(item != selected[other], True, "independent members receive distinct browser selections")
                                trace = page.request.get(url + f"/api/trace?turn={step + 1}").json()
                                events = [event for turn_trace in trace["turns"] for event in turn_trace["events"]]
                                completed = [event for event in events if event.get("action") == "checkpoint.complete"]
                                expect(len(completed), 1, "valid request ran exactly one Browser Use worker")
                                expect(completed[0]["detail"]["restored"], bool(step), "trace verifies worker restore without exposing selection")
                                public = wire([current, trace, self.cache("inspect", member=self.members[name]) if cold else []])
                                secrets = (*selected.values(), self.session_token, self.admission, self.credentials[other]["password"],
                                           os.environ[DSN_ENV], os.getenv("PGPASSWORD"))
                                expect(any(secret and secret in public for secret in secrets), False,
                                       "public state and trace do not expose checkpoint or transport secrets")
                                expect('"selectedItem"' in public, False, "private checkpoint fields are absent from public surfaces")
                                displays[name] = tuple(page.locator(".message-body").all_inner_texts())
                                if cold:
                                    member = self.members[name]
                                    through = step + 1
                                    durable = actionbase_json(self.base_url,
                                        f"/agent-store/v1/conversations/{member}/turns?limit={through}&throughTurn={through}")["turns"]
                                    expect([row["eventId"] for row in durable], [row["eventId"] for row in current["turns"]],
                                           "browser and durable event provenance agree")
                                    expect(any(value in wire(durable) for value in selected.values()), False,
                                           "public durable history does not expose private selections")
                                    self.expect_graph_turns(member, [{**row, "turnNumber": row["turn"]} for row in durable])
                                    if step == 0:
                                        expect(self.cache("clear", member=self.members[name]), 1, "drop only the member's hot cache")
            finally:
                browser.close()
            expect(calls, [], "PostgreSQL route never contacts the unusable Actionbase endpoint")
            if cold:
                expect(self.end_offset(), 2 * len(accounts), "only valid turns are present in Kafka")
        return displays


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="Agent Store launcher with Browser Use checkpoint support")
    parser.add_argument("--browser-use-python", required=True, type=Path, help="Interpreter with pinned Browser Use and Playwright installed")
    parser.add_argument("--kafka-bin", type=Path, required=True)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29637)
    parser.add_argument("--demo-port", type=int, default=29638)
    parser.add_argument("--peer-port", type=int, default=29639)
    parser.add_argument("--browser-channel")
    parser.add_argument("--layout", choices=("shared", "standalone", "both"), default="shared")
    args = parser.parse_args()
    if not os.getenv(DSN_ENV):
        parser.error(f"set {DSN_ENV} to the isolated PostgreSQL fixture")
    if not os.access(args.server, os.X_OK) or not os.access(args.browser_use_python, os.X_OK):
        parser.error("supply executable Agent Store and Browser Use interpreter paths")
    logs = Path(mkdtemp(prefix="agent-store-browser-use-backend-"))
    print(f"Logs: {logs}", flush=True)
    displays = {}
    layouts = ("shared", "standalone") if args.layout == "both" else (args.layout,)
    for layout in layouts:
        for backend in ("actionbase", "postgres"):
            folder = logs / f"{layout}-{backend}"
            folder.mkdir()
            displays[layout, backend] = BrowserUseBackend(args, folder).run(backend, shared=layout == "shared")
        expect(displays[layout, "actionbase"], displays[layout, "postgres"],
               "both backends show identical synthetic workflow")
    if args.layout == "both":
        for backend in ("actionbase", "postgres"):
            expect(displays["shared", backend]["alpha"], displays["standalone", backend]["alpha"],
                   "standalone and shared members see the same workflow")
    print(f"Browser Use cold backend parity passed on Actionbase and PostgreSQL ({args.layout}).")


if __name__ == "__main__":
    main()
