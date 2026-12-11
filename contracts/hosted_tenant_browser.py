#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Compare authenticated standalone and shared demo layouts on disposable services."""

import argparse
from base64 import b64encode
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import signal
import subprocess
import sys
import tempfile
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from immutable_edge import expect
from kafka_relay import eventually
from memory_entries import MemoryContract
from nanobot_web import NanobotBrowserContract, REPO
from stateless_workspace import WorkspaceStore, actionbase_json


ACCOUNTS = ("alpha", "beta")
KEY = "shared-fixture-key"
WORKSPACE_ROUTE = "/api/explorer?table=workspace"
MEMORY_ROUTE = "/api/explorer?table=memory_entries&runtime=zeroclaw"
CONVERSATION_ROUTE = "/api/explorer?table=conversation_turns"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def headers_for(credential):
    if credential is None:
        return {}
    joined = f"{credential['username']}:{credential['password']}".encode()
    return {"Authorization": "Basic " + b64encode(joined).decode("ascii")}


def http(url, *, credential=None, method="GET", body=None):
    headers = headers_for(credential)
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = Request(url, data=data, headers=headers, method=method)
    try:
        response = build_opener(NoRedirect()).open(request, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        return response.status, response.headers, response.read()


def document(reply, status, label):
    actual, headers, body = reply
    expect(actual, status, label)
    expect(headers.get("Cache-Control"), "no-store", "scoped response is not cacheable")
    return json.loads(body)


class HostedTenantBrowserContract(NanobotBrowserContract):
    def __init__(self, args, logs):
        super().__init__(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.store_port,
                         args.demo_port, args.browser_channel, "nanobot", {}, logs)
        self.peers = dict(zip(ACCOUNTS, (self.member, self.member + 1), strict=True))
        self.ports = dict(zip(ACCOUNTS, (self.demo_port, args.peer_port), strict=True))
        self.credentials = {name: {"username": name, "password": token_urlsafe(32)} for name in ACCOUNTS}
        self.issued_tokens = tuple(account["password"] for account in self.credentials.values())
        self.memory = MemoryContract(self.base_url)

    @contextmanager
    def hosted(self, layout, phase, names):
        shared = layout == "shared"
        port = self.demo_port if shared else self.ports[names[0]]
        origin = f"http://127.0.0.1:{port}"
        bases = {name: f"{origin}/tenants/{name}" if shared else origin for name in names}
        prefix = self.logs / f"{phase}-{names[0]}"
        auth_file = prefix.with_suffix(".auth.json")
        descriptor = os.open(auth_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            json.dump({str(self.peers[name]): self.credentials[name] for name in names}, output)
        member_args = [arg for name in names for arg in ("--tenant", f"{name}={self.peers[name]}")] if shared else [
            "--member-id", str(self.peers[names[0]]),
        ]
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("ACTIONBASE_DEMO_") and key != "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"}
        with prefix.with_suffix(".log").open("wb") as log:
            process = subprocess.Popen([
                "uv", "run", "--no-env-file", "examples/nanobot_web.py", "--base-url", self.base_url,
                "--port", str(port), "--tenant-auth-file", str(auth_file), *member_args,
            ], cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"authenticated demo exited before startup; see {prefix.with_suffix('.log')}")
                    account = names[0]
                    try:
                        return http(f"{bases[account]}/", credential=self.credentials[account])[0] == 200
                    except (URLError, TimeoutError):
                        return False

                eventually("authenticated demo readiness", ready)
                yield bases
            finally:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=10)
                auth_file.unlink()

    def scope(self, stack, layout, phase):
        if layout == "shared":
            return stack.enter_context(self.hosted(layout, phase, ACCOUNTS))
        return {name: stack.enter_context(self.hosted(layout, phase, (name,)))[name] for name in ACCOUNTS}

    def deny(self, bases, account, workspace, *, shared, through):
        base = bases[account]
        peer = "beta" if account == "alpha" else "alpha"
        blocked = "This rejected request must never mutate the fixture."
        revision = workspace["revision"]
        read_routes = ("/", "/demo.js", "/demo.css", "/favicon.png", "/api/state", "/api/workspace",
                       "/api/trace", "/api/trace?turn=1", "/api/trace?turn=latest", "/api/explorer",
                       "/unconfigured-resource",
                       WORKSPACE_ROUTE, CONVERSATION_ROUTE, MEMORY_ROUTE)
        updates = [
            ("POST", "/api/turns", {"throughTurn": through, "message": blocked}),
            ("PUT", "/api/workspace", {"revision": revision, "files": {"MEMORY.md": blocked}}),
            ("POST", WORKSPACE_ROUTE, {"revision": revision, "file": "IDENTITY.md", "content": blocked}),
            ("PUT", WORKSPACE_ROUTE, {"revision": revision, "file": "USER.md", "content": blocked}),
            ("DELETE", WORKSPACE_ROUTE, {"revision": revision, "file": "MEMORY.md"}),
            ("POST", MEMORY_ROUTE, {"key": KEY, "content": blocked}),
            ("DELETE", MEMORY_ROUTE, {"key": KEY}),
            ("POST", CONVERSATION_ROUTE, {}),
        ]
        cases = [(None, 401), ({"username": account, "password": "wrong-fixture-value"}, 401),
                 ({"username": "unconfigured", "password": self.credentials[account]["password"]}, 401),
                 (self.credentials[peer], 403 if shared else 401)]
        for credentials, expected in cases:
            for method, path, body in [("GET", path, None) for path in read_routes] + updates:
                actual, headers, response = http(base + path, credential=credentials, method=method, body=body)
                expect(actual, expected, f"{method} {path} denies mismatched authentication")
                expect(headers.get("Cache-Control"), "no-store", "authentication failure is not cacheable")
                challenge = headers.get("WWW-Authenticate", "")
                expect(challenge.startswith("Basic "), expected == 401, "only unauthorized requests receive a Basic challenge")
                expect(any(value.encode() in response for value in (*self.issued_tokens, blocked, *workspace["files"].values())),
                       False, "denial does not disclose scoped data or credentials")
        expect(http(base + "/unconfigured-resource", credential=self.credentials[account])[0], 404,
               "own authentication does not create an unknown resource")
        if shared:
            status, headers, _ = http(base)
            expect((status, headers.get("Location")), (308, f"/tenants/{account}/"),
                   "the bare known tenant alias only redirects to its canonical path")
            expect(http(base.removesuffix("/" + account) + "/unconfigured/", credential=self.credentials[account])[0],
                   404, "unknown tenant route is not an authentication domain")

    def view(self, page, base, account, workspace, displayed):
        browser_expect(page.locator("#member")).to_have_text(f"Member {self.peers[account]}")
        browser_expect(page.locator(".message-body")).to_have_text(displayed, use_inner_text=True)
        page.locator("#workspace-tab").click()
        browser_expect(page.get_by_role("textbox", name="USER.md", exact=True)).to_have_value(workspace["files"]["USER.md"])
        page.locator("#database-tab").click()
        page.locator("[data-database-table='workspace']").click()
        page.locator("#database-file").select_option("USER.md")
        browser_expect(page.locator("#database-content")).to_have_value(workspace["files"]["USER.md"])
        page.locator("[data-database-table='memory_entries']").click()
        runtime = page.locator("#database-runtime")
        if runtime.input_value() != "zeroclaw":
            runtime.select_option("zeroclaw")
        page.locator("#database-rows summary").filter(has_text=KEY).click()
        browser_expect(page.locator("#database-rows details[open] pre")).to_contain_text(f"{account}-privacy-marker keyed note")
        page.locator("[data-database-table='conversation_turns']").click()
        browser_expect(page.locator("#database-rows summary").first).to_contain_text(" → 1 · ")
        browser_expect(page.locator("#database-rows > li")).to_have_count(len(displayed) // 2)
        peer = "beta" if account == "alpha" else "alpha"
        expect(peer + "-privacy-marker" in page.locator("body").inner_text(), False,
               "authorized page does not render the other member's synthetic marker")
        expect(page.url, base + "/", "browser remains on the authorized tenant route")
        return page.locator(".message-body").all_inner_texts()

    def check_layout(self, layout):
        shared = layout == "shared"
        stores = {name: WorkspaceStore(self.base_url, self.peers[name]) for name in ACCOUNTS}
        workspace = {name: {"revision": 1, "files": {"USER.md": f"{name}-privacy-marker profile",
                                                      "MEMORY.md": f"{name}-privacy-marker memory"}} for name in ACCOUNTS}
        prompts = {name: f"{name}-privacy-marker first" for name in ACCOUNTS}
        after = {name: f"{name}-privacy-marker second" for name in ACCOUNTS}
        transcripts = {name: [prompts[name], f"You said: {prompts[name]}"] for name in ACCOUNTS}
        output = {}
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "hosted", batch_size=16) as (worker, _), sync_playwright() as playwright:
            browser = playwright.chromium.launch(channel=self.browser_channel)
            try:
                contexts = {}
                pages = {}
                with self.process("prepare", self.initial_group, extra_env=self.external), ExitStack() as stack:
                    for name in ACCOUNTS:
                        expect(stores[name].replace(0, workspace[name]["files"]), workspace[name], "fixture workspace revision")
                        self.memory.store(KEY, f"{name}-privacy-marker keyed note", member=self.peers[name])
                    bases = self.scope(stack, layout, "prepare")
                    for offset, account in enumerate(ACCOUNTS, 1):
                        origin = bases[account].split("/tenants/", 1)[0]
                        contexts[account] = browser.new_context(http_credentials={**self.credentials[account], "origin": origin})
                        page = pages[account] = contexts[account].new_page()
                        page.goto(bases[account] + "/", wait_until="domcontentloaded")
                        browser_expect(page.locator("#member")).to_have_text(f"Member {self.peers[account]}")
                        page.locator("#message").fill(prompts[account])
                        with page.expect_response(bases[account] + "/api/turns") as send:
                            page.locator("#message").press("Enter")
                        expect(send.value.status, 202, "the authenticated browser can send")
                        self.wait_offset(offset, worker)
                        output[account] = self.view(page, bases[account], account, workspace[account], transcripts[account])

                    for account in ACCOUNTS:
                        base = bases[account]
                        cred = self.credentials[account]
                        path = f"/agent-store/v1/conversations/{self.peers[account]}/turns?limit=1&throughTurn=1"
                        before = actionbase_json(self.base_url, path)
                        memory = self.memory.find(member=self.peers[account])
                        self.deny(bases, account, workspace[account], shared=shared, through=1)
                        if shared:
                            other_account = next(name for name in ACCOUNTS if name != account)
                            cross_page = contexts[account].new_page()
                            try:
                                response = cross_page.goto(bases[other_account] + "/", wait_until="domcontentloaded")
                                expect(response.status, 403, "the signed-in browser cannot navigate directly into the other tenant")
                            finally:
                                cross_page.close()
                        expect(stores[account].read(), workspace[account], "denials cannot change workspace bytes or revision")
                        expect(self.memory.find(member=self.peers[account]), memory, "denials cannot change keyed entries")
                        expect(actionbase_json(self.base_url, path), before, "denials cannot change durable conversation rows")
                        expect(self.end_offset(), 2, "denials do not publish conversations")
                        member = self.peers[account]
                        peer = "beta" if account == "alpha" else "alpha"
                        for endpoint in ("/api/state", "/api/workspace", "/api/trace?turn=1", WORKSPACE_ROUTE,
                                         CONVERSATION_ROUTE, MEMORY_ROUTE):
                            data = document(http(base + endpoint, credential=cred), 200, "authorized scoped read")
                            encoded = json.dumps(data)
                            expect(f"{peer}-privacy-marker" in encoded, False, "own REST view excludes other member's recorded marker")
                            expect(any(secret in encoded for secret in self.issued_tokens), False, "REST view omits credentials")
                            if endpoint in {WORKSPACE_ROUTE, CONVERSATION_ROUTE, MEMORY_ROUTE}:
                                expect([row["source"] for row in data["rows"]], [str(member)], "Explorer rows belong to this exact member")
                        page = pages[account]
                        page.locator("#workspace-tab").click()
                        editor = page.get_by_role("textbox", name="USER.md", exact=True)
                        updated = workspace[account]["files"]["USER.md"] + " updated"
                        editor.fill(updated)
                        page.locator("#workspace-save").click()
                        browser_expect(page.locator("#workspace-source")).to_have_text("Actionbase · Revision 2")
                        workspace[account] = {"revision": 2, "files": {**workspace[account]["files"], "USER.md": updated}}
                        expect(stores[account].read(), workspace[account], "authenticated browser saves only its workspace")
                        expect(self.cache("clear", member=member), 1, "clear only the test member's hot stream")

                with self.process("cold", self.initial_group, extra_env=self.external), ExitStack() as stack:
                    bases = self.scope(stack, layout, "cold")
                    for offset, account in enumerate(ACCOUNTS, 3):
                        page = pages[account]
                        page.reload(wait_until="domcontentloaded")
                        expect(self.view(page, bases[account], account, workspace[account], transcripts[account]), output[account],
                               "authenticated visible history survives service restart")
                        page.locator("#message").fill(after[account])
                        with page.expect_response(bases[account] + "/api/turns") as send:
                            page.locator("#message").press("Enter")
                        expect(send.value.status, 202, "authenticated browser sends after restart")
                        self.wait_offset(offset, worker)
                        transcripts[account] += [after[account], f"You said: {after[account]}\n\nPrevious message: {prompts[account]}"]
                        output[account] = self.view(page, bases[account], account, workspace[account], transcripts[account])
            finally:
                browser.close()
        for log in self.logs.glob("*.log"):
            expect(any(token in log.read_text(errors="replace") for token in self.issued_tokens), False,
                   "demo and service logs omit the generated passwords")
        return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18912)
    parser.add_argument("--demo-port", type=int, default=18913)
    parser.add_argument("--peer-port", type=int, default=18914)
    parser.add_argument("--browser-channel")
    args = parser.parse_args()
    ports = {args.store_port, args.demo_port, args.peer_port}
    if len(ports) != 3 or any(port < 1 or port > 65535 for port in ports):
        parser.error("choose three distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error("build or supply an executable Agent Store distribution")
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-hosted-tenant-browser-"))
    try:
        snapshots = {}
        for layout in ("standalone", "shared"):
            folder = logs / layout
            folder.mkdir()
            snapshots[layout] = HostedTenantBrowserContract(args, folder).check_layout(layout)
        expect(snapshots["shared"], snapshots["standalone"], "authorized user experience is identical in both layouts")
    except (AssertionError, KeyError, OSError, PlaywrightError, ValueError, subprocess.SubprocessError) as error:
        print(f"Hosted tenant browser contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Hosted tenant authorization and browser parity passed\nLogs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
