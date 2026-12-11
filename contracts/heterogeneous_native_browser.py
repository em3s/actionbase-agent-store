#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Compare per-member Nanobot and PicoClaw native checkpoints across demo layouts."""

import argparse
from base64 import b64encode
from contextlib import ExitStack, contextmanager
from copy import copy
import json
import os
from pathlib import Path
from secrets import token_hex, token_urlsafe
import signal
import subprocess
from tempfile import mkdtemp
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import sync_playwright

from cross_process_admission import ADMISSION_ENV
from immutable_edge import expect
from kafka_relay import eventually
from native_nanobot_browser import FORMAT as NANOBOT_FORMAT, NativeNanobotBrowserContract
from native_nanobot_browser import TOKEN_ENV, completion, tool_call, wire
from native_picoclaw_browser import FORMAT as PICO_FORMAT, native_evidence
from nanobot_web import REPO
from stateless_workspace import WorkspaceStore, model_fixture

RUNTIMES = {"alpha": "nanobot", "beta": "picoclaw"}
FORMATS = {"nanobot": NANOBOT_FORMAT, "picoclaw": PICO_FORMAT}
READ_ID = "heterogeneous-native-read"
INITIAL_REPLY = "The native provider has read the profile."
COLD_REPLY = "The earlier native tool result remains available."


class HeterogeneousBrowser(NativeNanobotBrowserContract):
    def __init__(self, args, logs):
        super().__init__(args, logs)
        self.runtime = "nanobot"
        self.runner = args.runner.resolve()
        self.admission_token = token_urlsafe(32)
        self.external[ADMISSION_ENV] = self.admission_token
        self.native_peer = self.peer
        self.native_peer.runtime = "picoclaw"
        self.native_peer.runner = self.runner
        self.credentials = {member: {"username": alias, "password": token_urlsafe(32)}
                            for alias, member in zip(RUNTIMES, (self.member, self.peer.member), strict=True)}
        self.native_peer.credentials = self.credentials

    @contextmanager
    def demo(self, phase, provider_env, *, tenants=None, homogeneous=False):
        if tenants:
            routing = [arg for alias, member in tenants.items() for arg in ("--tenant", f"{alias}={member}")]
            if not homogeneous:
                routing.extend(arg for alias in tenants for arg in ("--tenant-native-runtime", f"{alias}={RUNTIMES[alias]}"))
            else:
                routing.extend(("--native-runtime", "nanobot"))
            ready_url = f"{self.demo_url}/tenants/{next(iter(tenants))}/"
        else:
            routing = ["--member-id", str(self.member), "--native-runtime", self.runtime]
            ready_url = self.demo_url
        path = self.logs / f"{self.runtime}-{phase}.log"
        command = ["uv", "run", "--no-env-file", "examples/nanobot_web.py", "--base-url", self.base_url,
                   "--port", str(self.demo_port), *routing, "--runtime", f"picoclaw={self.runner}"]
        auth_file = path.with_suffix(".credentials")
        members = list(tenants.values()) if tenants else [self.member]
        with os.fdopen(os.open(auth_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump({str(member): self.credentials[member] for member in members}, stream)
        command.extend(("--tenant-auth-file", str(auth_file)))
        with path.open("wb") as log:
            process = subprocess.Popen(command, cwd=REPO, env={**os.environ, **provider_env},
                                       stdout=log, stderr=log, start_new_session=True)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"demo failed at startup, see {path}")
                    try:
                        with urlopen(ready_url, timeout=2) as response:
                            return response.status == 200
                    except HTTPError as error:
                        return error.code == 401
                    except (URLError, TimeoutError):
                        return False

                eventually("heterogeneous demo startup", ready)
                yield
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                auth_file.unlink()

    def checkpoint(self, client, row, runtime, status, *, member=None, authorized=True):
        query = urlencode({"runtime": runtime, "format": FORMATS[runtime], "throughTurn": row["turn"],
                           "eventId": row["eventId"]})
        member = client.member if member is None else member
        url = f"{self.base_url}/agent-store/internal/v1/sessions/{member}/checkpoint?{query}"
        headers = {"Authorization": f"Bearer {self.session_token}"} if authorized else {}
        try:
            response = urlopen(Request(url, headers=headers), timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, status, "private checkpoint status")
            if status != 200:
                return None
            record = json.load(response)
        expect((record["format"], record["eventId"]), (FORMATS[runtime], row["eventId"]), "private state provenance")
        return record["state"]

    def run_layout(self, shared):
        facts = {label: f"private-heterogeneous-{token_hex(12)}" for label in RUNTIMES}
        initial = {label: f"Read the synthetic profile once [{label}]." for label in RUNTIMES}
        follow = {label: f"Use the original native tool result [{label}]." for label in RUNTIMES}
        native_results = {}
        displays = {}
        offset = 0
        chronology = []
        identifiers = {phase: token_hex(16) for phase in ("prepare", "cold")}

        def verify_native(rows, label):
            runtime = RUNTIMES[label]
            name = "read_file" if runtime == "nanobot" else "mcp_demo_read_file"
            native_evidence(rows, facts[label], native_results[label], name=name, identity=READ_ID)
            expect(any(value in wire(rows) for other, value in facts.items() if other != label),
                   False, "native model traffic excludes the other member")

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            for label in RUNTIMES:
                if user == follow[label]:
                    verify_native(messages, label)
                    return completion(COLD_REPLY)
                if user == initial[label]:
                    tool = next((row for row in messages if row["role"] == "tool" and row.get("tool_call_id") == READ_ID), None)
                    if tool is None:
                        return tool_call(READ_ID, "read_file", {"path": "USER.md"})
                    expect(facts[label] in tool["content"], True, "real tool reads the member's profile")
                    native_results[label] = tool["content"]
                    return completion(INITIAL_REPLY)
            raise AssertionError("An unexpected browser request reached the model")

        def submit(page, client, message, runtime):
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(message)
            with page.expect_response(f"{client.demo_url}/api/turns", timeout=60_000) as exchange:
                page.locator("#message").press("Enter")
            response = exchange.value
            expect(response.status, 202, f"{runtime} browser submit {response.text() if response.status != 202 else ''}")
            return response.json()

        def reject_wrong_runtime(page, client, runtime, cursor):
            other = next(value for value in FORMATS if value != runtime)
            before = self.end_offset()
            response = page.request.post(f"{client.demo_url}/api/turns", data={
                "message": "This wrong runtime must be rejected.", "runtime": other, "provider": "live",
                "throughTurn": cursor, "requestId": token_hex(16),
            })
            expect(response.status, 409, f"{runtime} refuses the other runtime on its member route")
            invalid_model = page.request.post(f"{client.demo_url}/api/turns", data={
                "message": "This wrong model must be rejected.", "runtime": runtime, "provider": "unknown",
                "throughTurn": cursor, "requestId": token_hex(16),
            })
            expect(invalid_model.status, 400, f"{runtime} refuses an unknown model selection")
            expect(self.end_offset(), before, "invalid runtime and model selections never enqueue records")

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "heterogeneous", batch_size=16) as (worker, _), model_fixture(respond) as (provider, requests):
            env = {**provider, TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission_token,
                   "HOME": str(self.home), "TMPDIR": str(self.scratch),
                   "UV_CACHE_DIR": subprocess.check_output(["uv", "cache", "dir"], text=True).strip()}
            with sync_playwright() as playwright, ExitStack() as resources:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                resources.callback(browser.close)
                for phase in ("prepare", "cold"):
                    with self.process(phase, self.initial_group, extra_env=self.external), ExitStack() as demos:
                        clients = self.scope(demos, phase, env, shared=shared, peer=True)
                        if shared and phase == "prepare":
                            baseline = copy(self.peer)
                            beta_url = f"{baseline.demo_url}/tenants/beta"
                            with baseline.demo("homogeneous-baseline", env, tenants={"alpha": self.member, "beta": self.peer.member},
                                               homogeneous=True):
                                with browser.new_context(http_credentials=self.credentials[self.peer.member]) as browser_context:
                                    page = browser_context.new_page()
                                    page.goto(beta_url + "/", wait_until="domcontentloaded")
                                    response = page.request.post(beta_url + "/api/turns", data={
                                        "message": "A server-wide Nanobot configuration cannot run PicoClaw.",
                                        "runtime": "picoclaw", "provider": "live", "throughTurn": 0,
                                        "requestId": identifiers["prepare"],
                                    })
                                    expect(response.status, 409, "homogeneous fallback refuses the second native runtime")
                                    expect(requests, [], "baseline mixed runtime rejection reaches no provider")
                        for label, client in zip(RUNTIMES, clients, strict=True):
                            runtime = RUNTIMES[label]
                            workspace = WorkspaceStore(self.base_url, client.member)
                            if phase == "prepare":
                                workspace.replace(0, {"USER.md": facts[label] + "\n"})
                            with browser.new_context(http_credentials=self.credentials[client.member]) as context:
                                values = list(bytes.fromhex(identifiers[phase]))
                                context.add_init_script(f"""
                                    const random = crypto.getRandomValues.bind(crypto);
                                    crypto.getRandomValues = (buffer) => {{
                                      if (buffer instanceof Uint8Array && buffer.length === 16) {{
                                        buffer.set({values});
                                        return buffer;
                                      }}
                                      return random(buffer);
                                    }};
                                """)
                                page = context.new_page()
                                page.goto(f"{client.demo_url}/", wait_until="domcontentloaded")
                                if shared:
                                    other_member = next(peer.member for peer in clients if peer.member != client.member)
                                    credential = self.credentials[other_member]
                                    encoded = b64encode(f"{credential['username']}:{credential['password']}".encode()).decode()
                                    response = playwright.request.new_context(extra_http_headers={"Authorization": f"Basic {encoded}"})
                                    try:
                                        expect(response.get(f"{client.demo_url}/api/state").status, 403,
                                               "valid peer credentials cannot read this tenant")
                                    finally:
                                        response.dispose()
                                display = (initial[label], INITIAL_REPLY)
                                client.transcript(page, display if phase == "cold" else ())
                                turn = 1 if phase == "prepare" else 2
                                reject_wrong_runtime(page, client, runtime, turn - 1)
                                message = initial[label] if phase == "prepare" else follow[label]
                                receipt = submit(page, client, message, runtime)
                                expect("workspaceRevision" in receipt, False, "native reads do not mutate workspace")
                                offset += 1
                                self.wait_offset(offset, worker)
                                if phase == "cold":
                                    display += (follow[label], COLD_REPLY)
                                client.transcript(page, display)
                                rows = self.rows(client, turn)
                                expect([row["payload"]["runtime"] for row in rows], [runtime] * turn,
                                       "each member's chronology belongs to its configured native runtime")
                                row = rows[-1]
                                expect(row["payload"]["requestId"], identifiers[phase], "identical request IDs are scoped by member")
                                chronology.append((client.member, turn, runtime, identifiers[phase], row["eventId"]))
                                self.checkpoint(client, row, runtime, 401, authorized=False)
                                other_member = next(peer.member for peer in clients if peer.member != client.member)
                                self.checkpoint(client, row, runtime, 409, member=other_member)
                                checkpoint = self.checkpoint(client, row, runtime, 200)
                                if phase == "prepare":
                                    verify_native(checkpoint["messages"], label)
                                    workspace.replace(1, {})
                                expect(workspace.read(), {"revision": 2, "files": {}},
                                       "source removed and managed state remains unchanged")
                                surfaces = []
                                for path in ("/api/state", "/api/trace"):
                                    response = page.request.get(client.demo_url + path)
                                    expect(response.status, 200, "authorized member can read its public state")
                                    surfaces.append(response.json())
                                public = wire([rows, *surfaces, self.cache("inspect", member=client.member)])
                                for marker in (*facts.values(), self.session_token, self.admission_token, self.credentials[client.member]["password"]):
                                    expect(marker in public, False, "public API, cache and trace omit private data")
                                expect(READ_ID in wire(rows), False, "display rows omit native call identity")
                                expect(any(marker in page.locator("body").inner_text() for marker in facts.values()),
                                       False, "browser neither displays its tool fact nor the other member's")
                                if phase == "prepare":
                                    expect(self.cache("clear", member=client.member), 1, "drop the fixture member's hot stream")
                                displays[label] = tuple(page.locator(".message-body").all_inner_texts())
            expect(len(requests), 6, "two tool sequences and two single-request cold continuations")
            expect(self.end_offset(), offset, "leased admission appends one event per accepted turn")
            records = self.kafka("console-consumer", "--topic", self.topic, "--partition", "0", "--offset", "earliest",
                                 "--max-messages", str(offset), "--timeout-ms", "10000")
            events = [json.loads(record) for record in records.splitlines()]
            expect([(event["memberId"], event["turnNumber"], event["payload"]["runtime"],
                     event["payload"]["requestId"], event["eventId"]) for event in events],
                   chronology, "partition chronology exactly matches both admitted member receipts")
            expect(len({event["eventId"] for event in events}), offset, "same identities across members generate distinct events")
        for folder in (self.home, self.scratch):
            expect([file for file in folder.rglob("*") if file.is_file() and file.suffix != ".lock"],
                   [], "demo retains no local session files")
        return displays


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--runner", required=True, type=Path)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29527)
    parser.add_argument("--demo-port", type=int, default=29528)
    parser.add_argument("--peer-port", type=int, default=29529)
    parser.add_argument("--browser-channel")
    args = parser.parse_args()
    if len({args.store_port, args.demo_port, args.peer_port}) != 3:
        parser.error("use distinct loopback ports")
    root = Path(mkdtemp(prefix="agent-store-heterogeneous-native-"))
    print(f"Logs: {root}", flush=True)
    outcomes = []
    for shared in (False, True):
        logs = root / ("shared" if shared else "standalone")
        logs.mkdir()
        with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(logs / "trace.jsonl")}):
            outcomes.append(HeterogeneousBrowser(args, logs).run_layout(shared))
    expect(outcomes[0], outcomes[1], "both tenant transcripts match their standalone layout")
    print("Heterogeneous native browser parity passed in standalone and shared layouts.")


if __name__ == "__main__":
    main()
