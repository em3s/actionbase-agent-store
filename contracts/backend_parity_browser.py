#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Compare the same authenticated Nanobot browser flow on Actionbase and PostgreSQL."""

import argparse
from base64 import b64encode
from contextlib import ExitStack, contextmanager, nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe
import signal
import subprocess
from tempfile import mkdtemp
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from playwright.sync_api import expect as browser_expect, sync_playwright

from cross_process_admission import ADMISSION_ENV
from external_worker import ExternalWorkerContract
from immutable_edge import expect
from kafka_relay import eventually
from nanobot_web import REPO
from native_nanobot_browser import completion, wire
from stateless_workspace import model_fixture

DSN_ENV = "ACTIONBASE_DEMO_POSTGRES_DSN"
ACCOUNTS = ("alpha", "beta")


@contextmanager
def unused_actionbase():
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def rejected(self):
            calls.append(self.command)
            self.send_error(503)

        do_GET = do_POST = do_PUT = do_DELETE = rejected

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", calls
        finally:
            server.shutdown()
            thread.join()


class BackendBrowser(ExternalWorkerContract):
    def __init__(self, args, logs):
        super().__init__(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.store_port, logs)
        self.ports = dict(zip(ACCOUNTS, (args.demo_port, args.peer_port), strict=True))
        self.members = {name: int(self.run_id, 16) + index for index, name in enumerate(ACCOUNTS, start=1)}
        self.credentials = {name: {"username": name, "password": token_urlsafe(32)} for name in ACCOUNTS}
        self.browser_channel = args.browser_channel
        self.admission = token_urlsafe(32)
        self.external[ADMISSION_ENV] = self.admission

    @contextmanager
    def demo(self, backend, base, members, label, provider, *, shared):
        origin = f"http://127.0.0.1:{self.ports[members[0]]}"
        urls = {name: f"{origin}/tenants/{name}" if shared else origin for name in members}
        routes = [argument for name in members for argument in ("--tenant", f"{name}={self.members[name]}")] if shared else [
            "--member-id", str(self.members[members[0]]),
        ]
        log_path = self.logs / f"{label}-{members[0]}.log"
        auth_path = log_path.with_suffix(".auth.json")
        descriptor = os.open(auth_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump({str(self.members[name]): self.credentials[name] for name in members}, stream)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("ACTIONBASE_DEMO_") and key not in {ADMISSION_ENV, "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"}}
        env.update(provider)
        if backend == "postgres":
            env[DSN_ENV] = os.environ[DSN_ENV]
        else:
            env[ADMISSION_ENV] = self.admission
        uv_args = ["--with", "psycopg[binary]==3.3.10"] if backend == "postgres" else []
        backend_args = ["--backend", backend] if backend == "postgres" else []
        command = ["uv", "run", "--no-env-file", *uv_args, "examples/nanobot_web.py", *backend_args,
                   "--base-url", base, "--port", str(self.ports[members[0]]), "--tenant-auth-file", str(auth_path), *routes]
        try:
            with log_path.open("wb") as log:
                process = subprocess.Popen(command, cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True)
                try:
                    def ready():
                        if process.poll() is not None:
                            raise AssertionError(f"backend demo startup failed, see {log_path}")
                        try:
                            with urlopen(urls[members[0]] + "/", timeout=2) as response:
                                return response.status == 200
                        except HTTPError as error:
                            return error.code == 401
                        except (URLError, TimeoutError):
                            return False

                    eventually("authenticated backend startup", ready)
                    yield urls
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

    def run(self, backend, *, shared):
        prompts = {name: (f"Remember the first display fact for {name}.", f"Use the retained display fact for {name}.")
                   for name in ACCOUNTS}
        replies = {name: (f"**Saved** the first display fact for {name}.", f"**Recalled** the exact prior exchange for {name}.")
                   for name in ACCOUNTS}
        files = {name: {"USER.md": f"profile-{name}-{token_hex(12)}"} for name in ACCOUNTS}
        markers = {name: files[name]["USER.md"] for name in ACCOUNTS}
        notes = {name: f"Managed note for {name}." for name in ACCOUNTS}
        request_ids = [token_hex(16), token_hex(16)]
        seen = []
        receipts = {}
        views = {}
        offset = 0

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            for name, (first, second) in prompts.items():
                if user not in (first, second):
                    continue
                other = next(account for account in ACCOUNTS if account != name)
                expect(markers[other] in wire(messages), False, "another member's workspace is not sent to the model")
                expect(markers[name] in wire(messages), True, "model receives the member's managed profile")
                expected = [] if user == first else [("user", first), ("assistant", replies[name][0])]
                prior = [(row["role"], row["content"]) for row in messages if row["role"] in ("user", "assistant")][:-1]
                expect(prior, expected, "same model sees the exact member dialogue after restart")
                seen.append((name, user))
                return completion(replies[name][0 if user == first else 1])
            raise AssertionError("unexpected request reached the model")

        is_actionbase = backend == "actionbase"
        if is_actionbase:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        worker_scope = self.worker(self.token, backend, batch_size=16) if is_actionbase else nullcontext((None, None))
        with unused_actionbase() as (unused_url, unexpected), worker_scope as (worker, _), model_fixture(respond) as (provider, _):
            base = self.base_url if is_actionbase else unused_url
            with sync_playwright() as playwright, ExitStack() as resources:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                resources.callback(browser.close)
                for phase, step in (("compose", 0), ("restart", 1)):
                    server_scope = self.process(phase, self.initial_group, extra_env=self.external) if is_actionbase else nullcontext()
                    with server_scope, ExitStack() as demos:
                        if shared:
                            urls = demos.enter_context(self.demo(backend, base, ACCOUNTS, phase, provider, shared=True))
                        else:
                            urls = {}
                            for name in ACCOUNTS:
                                urls.update(demos.enter_context(self.demo(backend, base, (name,), phase, provider, shared=False)))
                        for name in ACCOUNTS:
                            url = urls[name]
                            other = next(account for account in ACCOUNTS if account != name)
                            with browser.new_context(http_credentials=self.credentials[name]) as context:
                                fixture_bytes = list(bytes.fromhex(request_ids[step]))
                                context.add_init_script(f"""
                                    const generate = crypto.getRandomValues.bind(crypto);
                                    crypto.getRandomValues = (array) => {{
                                      if (array instanceof Uint8Array && array.length === 16) {{
                                        array.set({fixture_bytes});
                                        return array;
                                      }}
                                      return generate(array);
                                    }};
                                """)
                                page = context.new_page()
                                page.goto(url + "/", wait_until="domcontentloaded")
                                browser_expect(page.locator("#member")).to_have_text(f"Member {self.members[name]}")
                                state_endpoint, workspace_endpoint = url + "/api/state", url + "/api/workspace"
                                state = page.request.get(state_endpoint).json()
                                expect(state["throughTurn"], step, "canonical conversation cursor")
                                if not is_actionbase:
                                    expect(state.get("backend"), "postgres", "postgres route identifies its selected backend")
                                    expect(state.get("capabilities", {}).get("graph"), False,
                                           "PostgreSQL advertises no Actionbase graph capability")
                                if shared:
                                    credential = self.credentials[other]
                                    auth = b64encode(f"{credential['username']}:{credential['password']}".encode()).decode()
                                    impostor = playwright.request.new_context(extra_http_headers={"Authorization": f"Basic {auth}"})
                                    try:
                                        expect(impostor.get(state_endpoint).status, 403, "peer account cannot read this tenant")
                                        expect(impostor.put(workspace_endpoint, data={"revision": step, "files": {}}).status,
                                               403, "peer account cannot mutate this tenant")
                                    finally:
                                        impostor.dispose()
                                if step == 0:
                                    seed = page.request.put(workspace_endpoint, data={"revision": 0, "files": files[name]})
                                    expect(seed.status, 200, "member workspace seed")
                                    stale = page.request.put(workspace_endpoint, data={"revision": 0, "files": {}})
                                    expect(stale.status, 409, "stale compare-and-set workspace mutation is rejected")
                                else:
                                    browser_expect(page.locator(".message-body")).to_have_text(
                                        [prompts[name][0], replies[name][0].replace("**", "")], timeout=45_000)
                                    before = len(seen)
                                    stale_delivery = page.request.post(url + "/api/turns", data={
                                        "message": prompts[name][0], "runtime": "nanobot", "provider": "live",
                                        "throughTurn": 0, "requestId": request_ids[0],
                                    })
                                    expect(stale_delivery.status, 202, "fresh demo recovers a confirmed prior receipt")
                                    expect(stale_delivery.json(), receipts[name], "cold duplicate returns the exact prior receipt")
                                    expect(len(seen), before, "replaying a receipt after restart does not invoke the provider")
                                workspace = page.request.get(workspace_endpoint).json()
                                expected_files = {**files[name], "MEMORY.md": notes[name]}
                                expect(workspace, {"revision": 2, "files": expected_files} if step else {"revision": 1, "files": files[name]},
                                       "workspace bytes and revision survived")
                                page.locator("#workspace-tab").click()
                                browser_expect(page.get_by_role("textbox", name="USER.md", exact=True)).to_have_value(files[name]["USER.md"])
                                notes_editor = page.get_by_role("textbox", name="MEMORY.md", exact=True)
                                if step == 0:
                                    notes_editor.fill(notes[name])
                                    with page.expect_response(lambda response: response.url == workspace_endpoint and
                                                              response.request.method == "PUT") as save:
                                        page.locator("#workspace-save").click()
                                    expect(save.value.status, 200, "browser writes the edited managed note")
                                    workspace = save.value.json()
                                    expect(workspace, {"revision": 2, "files": expected_files}, "browser edits preserve other files")
                                browser_expect(notes_editor).to_have_value(notes[name])
                                page.locator("#provider").select_option("live")
                                page.locator("#message").fill(prompts[name][step])
                                with page.expect_response(url + "/api/turns", timeout=60_000) as exchange:
                                    page.locator("#message").press("Enter")
                                accepted = exchange.value
                                expect(accepted.status, 202, "Nanobot browser request accepted")
                                if step == 0:
                                    receipts[name] = accepted.json()
                                offset += 1
                                if is_actionbase:
                                    eventually("durable worker offset", lambda: self.committed(self.initial_group) == offset)
                                expected_text = [value for pair in zip(prompts[name][:step + 1], replies[name][:step + 1], strict=True)
                                                 for value in (pair[0], pair[1].replace("**", ""))]
                                browser_expect(page.locator(".message-body")).to_have_text(expected_text, timeout=45_000)
                                browser_expect(page.locator(".message-body strong")).to_have_count(step + 1)
                                before = len(seen)
                                duplicate = page.request.post(url + "/api/turns", data={
                                    "message": prompts[name][step], "runtime": "nanobot", "provider": "live",
                                    "throughTurn": step, "requestId": request_ids[step],
                                })
                                expect(duplicate.status, 202, "accepted duplicate returns its receipt")
                                expect(duplicate.json(), accepted.json(), "duplicate returns the exact same receipt")
                                conflict = page.request.post(url + "/api/turns", data={
                                    "message": "A different input with a reused request ID.", "runtime": "nanobot",
                                    "provider": "live", "throughTurn": step, "requestId": request_ids[step],
                                })
                                expect(conflict.status, 409, "same request ID with different input is rejected")
                                expect(len(seen), before, "duplicate and conflicting delivery do not invoke Nanobot again")
                                state_response = page.request.get(state_endpoint)
                                trace = page.request.get(url + "/api/trace")
                                expect(trace.status, 200, "authorized trace")
                                state = state_response.json()
                                expect(state["throughTurn"], step + 1, "duplicate does not create another turn")
                                expect([row["payload"]["requestId"] for row in state["turns"]], request_ids[:step + 1],
                                       "same request IDs have independent per-member order")
                                public = wire([state, trace.json(), workspace])
                                for marker in (markers[other], self.credentials[other]["password"], self.admission, os.environ.get(DSN_ENV), os.environ.get("PGPASSWORD")):
                                    if not marker:
                                        continue
                                    expect(marker in public, False, "public state and trace omit private transport data and peer state")
                                views[name] = (tuple(page.locator(".message-body").all_inner_texts()), workspace["revision"],
                                               workspace["files"]["MEMORY.md"])
                                if is_actionbase and not step:
                                    expect(self.cache("clear", member=self.members[name]), 1,
                                           "drop the fixture member's hot history before restart")
            expect(seen, [(name, prompts[name][step]) for step in range(2) for name in ACCOUNTS],
                   "exactly one provider call per accepted unique turn")
            if is_actionbase:
                expect(self.end_offset(), 4, "actual ingress has no duplicate event")
            expect(unexpected, [], "PostgreSQL-only flow never contacts the unusable Actionbase URL")
        return views


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", type=Path, required=True)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29567)
    parser.add_argument("--demo-port", type=int, default=29568)
    parser.add_argument("--peer-port", type=int, default=29569)
    parser.add_argument("--browser-channel")
    parser.add_argument("--only", choices=("actionbase", "postgres"), help="Run just one backend for diagnosis.")
    args = parser.parse_args()
    if args.only != "actionbase" and not os.environ.get(DSN_ENV):
        parser.error(f"set {DSN_ENV} to an isolated test database")
    if len({args.store_port, args.demo_port, args.peer_port}) != 3:
        parser.error("use distinct loopback ports")
    logs = Path(mkdtemp(prefix="agent-store-backend-parity-"))
    print(f"Logs: {logs}", flush=True)
    runs = {}
    for backend in (args.only,) if args.only else ("actionbase", "postgres"):
        for shared in (False, True):
            directory = logs / f"{backend}-{'shared' if shared else 'standalone'}"
            directory.mkdir()
            runs[(backend, shared)] = BackendBrowser(args, directory).run(backend, shared=shared)
    baseline = runs[(args.only or "actionbase", False)]
    for result in runs.values():
        expect(result, baseline, "both members see identical rendered behavior across tested backend and layout")
    print(f"Nanobot authenticated browser parity passed ({args.only or 'Actionbase and PostgreSQL'}).")


if __name__ == "__main__":
    main()
