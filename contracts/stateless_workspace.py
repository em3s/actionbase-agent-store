#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Exercise shared Actionbase workspace state across agent runtimes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from copy import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from threading import Lock, Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from immutable_edge import expect
from nanobot_web import NanobotBrowserContract, REPO, RUNTIME_LABELS


DOCUMENTS = ("SOUL.md", "MEMORY.md", "USER.md", "IDENTITY.md", "AGENTS.md")
UNKNOWN_TOOL = "Boundary probe with an unavailable write tool"
BLOCKED_READ = "Boundary probe with an unavailable file reader"
INVALID_TOOL = "Boundary probe with an invalid statistics argument"
NATIVE_STATS = {
    "nanobot": "conversation_stats",
    "openclaw": "demo__conversation_stats",
    "zeroclaw": "demo__conversation_stats",
    "picoclaw": "mcp_demo_conversation_stats",
    "hermes": "conversation_stats",
    "nanoclaw": "mcp__demo__conversation_stats",
}


def stats_prompt(runtime):
    return f"Use conversation_stats with last_n: 1 via {RUNTIME_LABELS[runtime]}."


def stats_reply(runtime):
    return f"The read-only tool completed via {RUNTIME_LABELS[runtime]}."


def workspace_files(nonce):
    return {name: f"{name.removesuffix('.md').lower()}-marker-{nonce}" for name in DOCUMENTS}


def actionbase_json(base_url, path, *, method="GET", body=None, status=200, timeout=10):
    headers = {"Content-Type": "application/json"} if body is not None else {}
    data = json.dumps(body).encode() if body is not None else None
    request = Request(base_url + path, data=data, headers=headers, method=method)
    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as error:
        response = error
    with response:
        expect(response.status, status, f"{method} {path}")
        payload = response.read()
        return json.loads(payload) if payload and status < 300 else None


class WorkspaceStore:
    def __init__(self, base_url, member):
        self.base_url = base_url
        self.path = f"/agent-store/v1/workspaces/{member}"

    def read(self):
        return actionbase_json(self.base_url, self.path)

    def replace(self, revision, files, *, status=200):
        return actionbase_json(self.base_url, self.path, method="PUT",
                               body={"revision": revision, "files": files}, status=status)


@contextmanager
def model_fixture(respond):
    """Serve a deterministic loopback model and record the real JSON requests."""
    requests = []
    request_lock = Lock()

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, content_type, payload):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_POST(self):
            if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != "Bearer fixture-only":
                self.send_error(400)
                return
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 1024 * 1024:
                self.send_error(400)
                return
            request = json.loads(self.rfile.read(size))
            with request_lock:
                requests.append(request)
                response = respond(request)
            if response is None:
                self.send_error(502, "Fixture model declined this request")
                return
            if request.get("stream"):
                model = request["model"]
                message = response["message"]
                delta = {key: message[key] for key in ("content", "tool_calls") if message.get(key) is not None}
                if "tool_calls" in delta:
                    delta["tool_calls"] = [{"index": index, **call} for index, call in enumerate(delta["tool_calls"])]
                stream = [
                    {"delta": {"role": "assistant"}, "finish_reason": None},
                    {"delta": delta, "finish_reason": None},
                    {"delta": {}, "finish_reason": response["finish_reason"]},
                ]
                chunks = [
                    {"id": "fixture", "model": model, "created": 0, "object": "chat.completion.chunk",
                     "choices": [{"index": 0, **choice}]}
                    for choice in stream
                ]
                payload = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks)
                self.reply(200, "text/event-stream", (payload + "data: [DONE]\n\n").encode())
            else:
                self.reply(200, "application/json", json.dumps({"choices": [response]}).encode())

        def log_message(self, _format, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield {
                "ACTIONBASE_DEMO_API_BASE": f"http://127.0.0.1:{server.server_port}/v1",
                "ACTIONBASE_DEMO_API_KEY": "fixture-only",
            }, requests
        finally:
            server.shutdown()
            thread.join()


class StatelessWorkspaceContract(NanobotBrowserContract):
    def __init__(self, args, runtime_paths, logs):
        super().__init__(
            args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap,
            args.store_port, args.demo_port, args.browser_channel, "nanobot", runtime_paths, logs,
        )
        self.peer = copy(self)
        self.peer.member += 1
        self.peer.demo_port = args.peer_port
        self.peer.demo_url = f"http://127.0.0.1:{args.peer_port}"
        self.peer.logs = logs / "peer"
        self.peer.logs.mkdir()
        self.host = logs / "host"
        self.host.mkdir()
        self.scratch = logs / "scratch"
        self.scratch.mkdir()
        self.host_files = workspace_files(f"host-must-not-be-read-{self.run_id}")
        for path, content in self.host_files.items():
            (self.host / path).write_text(content, encoding="utf-8")
        self.primary_files = workspace_files(f"primary-{self.run_id}")
        self.peer_files = workspace_files(f"peer-{self.run_id}")
        self.primary_store = WorkspaceStore(self.base_url, self.member)
        self.peer_store = WorkspaceStore(self.base_url, self.peer.member)

    def check_request(self, request, own, foreign, previous=None):
        wire = json.dumps(request, ensure_ascii=False)
        for marker in own.values():
            expect(marker in wire, True, "runtime sees the stored member document")
        for marker in (*foreign.values(), *self.host_files.values()):
            expect(marker in wire, False, "runtime sees no unrelated document content")
        if previous is not None:
            expect(previous in wire, True, "runtime sees the previous conversation turn")

    def check_local(self):
        expect(sorted(path.name for path in self.host.iterdir()), sorted(self.host_files),
               "runtime adds no files to the preexisting data directory")
        expect({path.name: path.read_text(encoding="utf-8") for path in self.host.iterdir()},
               self.host_files, "runtime leaves preexisting files unchanged")
        # uv can retain lockfiles in TMPDIR. No runtime workspace or member data
        # may persist in this fixture directory once a turn has returned.
        expect([path.name for path in self.scratch.iterdir()
                if not (path.is_file() and path.name.startswith("uv-") and path.suffix == ".lock")],
               [], "runtime scratch workspaces have been discarded")

    def check_tool_capability(self, request, *, must_advertise=False):
        tools = request.get("tools") or []
        names = [tool["function"]["name"] for tool in tools]
        if must_advertise:
            expect(len(names), 1, "exactly one callable workspace demo tool")
        expect(set(names) <= set(NATIVE_STATS.values()), True, "only the read-only stats capability is advertised")

    def verify_workspace_save(self, page, prior):
        page.locator("#workspace-tab").click()
        page.locator("#workspace-file").select_option("MEMORY.md")
        browser_expect(page.locator("#workspace-source")).to_have_text(f"Actionbase · Revision {prior['revision']}")
        browser_expect(page.locator("#workspace-editor")).to_have_value(prior["files"]["MEMORY.md"])
        self.primary_store.replace(prior["revision"], {
            **prior["files"], "MEMORY.md": f"memory-winner-{self.run_id}",
        })
        page.locator("#workspace-editor").fill("stale-edits-must-not-win")
        page.locator("#workspace-save").click()
        browser_expect(page.locator("#workspace-status")).to_contain_text("A newer revision exists")
        browser_expect(page.locator("#workspace-editor")).to_have_value("stale-edits-must-not-win")
        page.once("dialog", lambda dialog: dialog.accept())
        page.locator("#workspace-reload").click()
        browser_expect(page.locator("#workspace-editor")).to_have_value(f"memory-winner-{self.run_id}")
        new_memory = f"memory-marker-admin-{self.run_id}"
        page.locator("#workspace-editor").fill(new_memory)
        page.locator("#workspace-save").click()
        browser_expect(page.locator("#workspace-source")).to_have_text(f"Actionbase · Revision {prior['revision'] + 2}")
        state = self.primary_store.read()
        expect(state["files"], {**prior["files"], "MEMORY.md": new_memory}, "only the approved workspace edit wins")
        self.primary_files = state["files"]
        return state

    def request_turn(self, demo, prompt, through_turn, *, runtime="nanobot", status=202):
        return actionbase_json(
            demo.demo_url, "/api/turns", method="POST", status=status, timeout=60,
            body={"message": prompt, "throughTurn": through_turn,
                  "runtime": runtime, "provider": "live"},
        )

    def check_workspace_restore(self, turn_number, revision, files):
        snapshot = self.trace(turn_number)
        events = [event for turn in snapshot["turns"] for event in turn["events"]]
        restored = next((event["detail"] for event in events
                         if event["component"] == "Runtime"
                         and event["action"] == "Restore Actionbase workspace"), None)
        if restored is None:
            raise AssertionError("missing workspace restore boundary event")
        expect(restored["source"], "Actionbase", "canonical workspace source")
        expect(restored["revision"], revision, "fresh runtime reads the current workspace revision")
        expect(sorted(restored["files"]), sorted(files), "fresh runtime observes the member document set")
        expect(restored["freshScratch"], True, "runtime starts in empty scratch")

    def check_trace_redaction(self):
        primary_trace = json.dumps(self.trace(), ensure_ascii=False)
        peer_trace = json.dumps(self.peer.trace(), ensure_ascii=False)
        for marker in (*self.primary_files.values(), *self.peer_files.values(), *self.host_files.values()):
            expect(marker in primary_trace or marker in peer_trace, False,
                   "raw workspace documents stay out of demo traces")

    def verify_tool_boundary(self, page, worker, requests, transcript, through_turn, workspace):
        rejected = (
            ("nanobot", UNKNOWN_TOOL),
            ("nanobot", BLOCKED_READ),
            ("nanobot", INVALID_TOOL),
            ("openclaw", UNKNOWN_TOOL),
            ("nanoclaw", INVALID_TOOL),
        )
        for runtime, prompt in rejected:
            start = len(requests)
            self.request_turn(self, prompt, through_turn, runtime=runtime, status=502)
            expect(len(requests), start + 1, "rejected call originates from the actual model request")
            expect(any(row.get("role") == "user" and row.get("content") == prompt
                       for row in requests[-1]["messages"]), True, "fixture model observed the rejection probe")
        expect(self.end_offset(), through_turn + 1, "rejected tool calls do not append conversation events")
        expect(self.primary_store.read(), workspace, "rejected tool calls do not change the workspace")
        failed_turn = self.trace(through_turn + 1)
        events = [event for turn in failed_turn["turns"] for event in turn["events"]]
        expect(sum(event["action"] == "POST /api/turns failed" and event["detail"].get("status") == 502
                   for event in events), len(rejected), "all rejected calls produce a normalized boundary failure")
        expect([event for event in events if event["action"] == "tool.call"], [],
               "invalid or unavailable tools never cross the execution boundary")
        self.check_local()

        for runtime in RUNTIME_LABELS:
            start = len(requests)
            pair = (stats_prompt(runtime), stats_reply(runtime))
            self.submit(page, pair, transcript, provider="live", runtime=runtime)
            transcript += pair
            through_turn += 1
            self.wait_offset(through_turn + 1, worker)
            round_requests = requests[start:]
            for request in round_requests:
                self.check_tool_capability(request)
            self.check_tool_capability(round_requests[0], must_advertise=True)
            tool_name = round_requests[0]["tools"][0]["function"]["name"]
            exposed_name = "conversation_stats" if runtime == "nanoclaw" else NATIVE_STATS[runtime]
            expect(tool_name, exposed_name, f"{RUNTIME_LABELS[runtime]} provider tool name")
            expected_counts = [1, 2] if runtime == "nanobot" else [1]
            observed_counts = []
            for request in round_requests[1:]:
                messages = request["messages"]
                last_result = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                if last_result is None:
                    continue
                last_call = next(call for row in reversed(messages)
                                 for call in (row.get("tool_calls") or [])
                                 if call["id"] == last_result["tool_call_id"])
                expect(last_call["function"]["name"], tool_name, "model receives the native tool's result")
                observed_counts.append(json.loads(last_result["content"]))
            expected = [{"turns": count, "userMessages": count, "assistantMessages": count}
                        for count in expected_counts]
            expect(observed_counts, expected, "next model requests receive each native result in order")
            snapshot = self.trace(through_turn)
            events = [event for turn in snapshot["turns"] for event in turn["events"]]
            outcomes = [event["detail"] for event in events if event["action"] == "tool.result"]
            success_status = "ok" if runtime == "nanobot" else "success"
            expect([(outcome["status"], outcome["result"]) for outcome in outcomes],
                   [(success_status, item) for item in expected], "normalized successful tool results")
            expect([outcome.get("nativeName", outcome["name"]) for outcome in outcomes],
                   [NATIVE_STATS[runtime]] * len(expected), "runtime traces record the native tool name")
            expect(self.primary_store.read(), workspace, "successful read-only tool leaves the workspace unchanged")
            self.check_local()
        return through_turn

    def run(self):
        runtimes = tuple(RUNTIME_LABELS)
        primary_pairs = [(f"Conversation prompt {number}", f"Fixture reply {number}")
                         for number in range(1, len(runtimes) + 1)]
        peer_pair = ("Peer conversation prompt", "Fixture reply for peer")
        empty_peer = ("Question after removing peer documents", "Fixture reply without a workspace")
        prompts = dict([*primary_pairs, peer_pair, empty_peer])

        def respond(request):
            messages = request["messages"]
            user = next((row.get("content") for row in reversed(messages) if row.get("role") == "user"), None)
            for runtime in RUNTIME_LABELS:
                if user != stats_prompt(runtime):
                    continue
                results = [row for row in messages if row.get("role") == "tool"]
                if len(results) == (2 if runtime == "nanobot" else 1):
                    return {"index": 0, "message": {"role": "assistant", "content": stats_reply(runtime)},
                            "finish_reason": "stop"}
                tools = request.get("tools") or []
                if not tools:
                    return None
                return tool_call(tools[0]["function"]["name"], {"last_n": len(results) + 1}, len(results))
            for prompt, name, arguments in (
                (INVALID_TOOL, "conversation_stats", {"last_n": 0}),
                (BLOCKED_READ, "read_file", {"path": str(self.host / "MEMORY.md")}),
                (UNKNOWN_TOOL, "write_file", {
                    "path": str(self.host / "MEMORY.md"), "content": "forbidden overwrite",
                }),
            ):
                if user == prompt:
                    return tool_call(name, arguments, 0)
            reply = prompts.get(user) if isinstance(user, str) else None
            if reply:
                return {"index": 0, "message": {"role": "assistant", "content": reply}, "finish_reason": "stop"}
            return None

        def tool_call(name, arguments, index):
            return {"index": 0, "finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": None, "tool_calls": [{
                    "id": f"fixture-tool-{index}", "type": "function",
                    "function": {"name": name, "arguments": json.dumps(arguments)},
                }],
            }}

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "stateless", batch_size=16) as (worker, _):
            with model_fixture(respond) as (provider_env, requests), sync_playwright() as playwright:
                env = {
                    **provider_env,
                    "HOME": str(self.host),
                    "TMPDIR": str(self.scratch),
                    "UV_CACHE_DIR": subprocess.check_output(["uv", "cache", "dir"], text=True).strip(),
                }
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    primary_page = browser.new_page()
                    peer_page = browser.new_page()
                    for page in (primary_page, peer_page):
                        page.set_default_timeout(45_000)
                    with ExitStack() as demos:
                        with self.process("stateless-initial", self.initial_group, extra_env=self.external):
                            expect(self.primary_store.read(), {"revision": 0, "files": {}}, "initial primary workspace")
                            expect(self.peer_store.read(), {"revision": 0, "files": {}}, "initial peer workspace")
                            self.primary_store.replace(0, {**self.primary_files, "TOOLS.md": "disallowed"}, status=400)
                            primary_state = self.primary_store.replace(0, self.primary_files)
                            peer_state = self.peer_store.replace(0, self.peer_files)
                            demos.enter_context(self.demo("initial", env))
                            demos.enter_context(self.peer.demo("initial", env))
                            with ThreadPoolExecutor(max_workers=2) as executor:
                                first = executor.submit(self.request_turn, self, primary_pairs[0][0], 0)
                                second = executor.submit(self.request_turn, self.peer, peer_pair[0], 0)
                                expect(first.result()["throughTurn"], 1, "primary first turn")
                                expect(second.result()["throughTurn"], 1, "peer first turn")
                            self.wait_offset(2, worker)
                            self.check_workspace_restore(1, primary_state["revision"], self.primary_files)
                            self.peer.check_workspace_restore(1, peer_state["revision"], self.peer_files)
                            expect(len(requests), 2, "parallel first turns reach the fixture")
                            by_peer_prompt = {
                                peer_pair[0] in json.dumps(request, ensure_ascii=False): request for request in requests
                            }
                            self.check_request(by_peer_prompt[False], self.primary_files, self.peer_files)
                            self.check_request(by_peer_prompt[True], self.peer_files, self.primary_files)
                            primary_page.goto(self.demo_url, wait_until="domcontentloaded")
                            peer_page.goto(self.peer.demo_url, wait_until="domcontentloaded")
                            self.transcript(primary_page, primary_pairs[0])
                            self.peer.transcript(peer_page, peer_pair)
                            primary_state = self.verify_workspace_save(primary_page, primary_state)
                            expect(self.cache("clear", member=self.member), 1, "remove primary test cache")
                            expect(self.cache("clear", member=self.peer.member), 1, "remove peer test cache")
                            self.check_local()

                        calls_before = len(requests)
                        self.request_turn(self, primary_pairs[1][0], 1, status=503)
                        expect(len(requests), calls_before, "unavailable Actionbase prevents model invocation")

                    with self.process("stateless-restart", self.initial_group, extra_env=self.external):
                        expect(self.primary_store.read(), primary_state, "primary workspace survives restart")
                        expect(self.peer_store.read(), peer_state, "peer workspace survives restart")
                        with self.demo("cold", env), self.peer.demo("cold", env):
                            primary_page.reload(wait_until="domcontentloaded")
                            peer_page.reload(wait_until="domcontentloaded")
                            self.transcript(primary_page, primary_pairs[0])
                            self.peer.transcript(peer_page, peer_pair)
                            transcript = primary_pairs[0]
                            for index, runtime in enumerate(runtimes[1:], start=1):
                                count = len(requests)
                                pair = primary_pairs[index]
                                self.submit(primary_page, pair, transcript, provider="live", runtime=runtime)
                                expect(len(requests), count + 1, "one new model request for the switched runtime")
                                self.check_request(requests[-1], self.primary_files, self.peer_files,
                                                   previous=primary_pairs[index - 1][1])
                                self.check_tool_capability(requests[-1])
                                transcript += pair
                                self.wait_offset(index + 2, worker)
                                self.check_workspace_restore(index + 1, primary_state["revision"], self.primary_files)
                                self.check_local()
                            self.peer.transcript(peer_page, peer_pair)
                            expect(self.primary_store.read(), primary_state, "read-only turns leave documents unchanged")
                            expect(self.peer_store.read(), peer_state, "other member documents are unchanged")
                            self.check_trace_redaction()
                            completed = self.verify_tool_boundary(
                                primary_page, worker, requests, transcript, len(runtimes), primary_state,
                            )
                            expect(self.peer_store.replace(peer_state["revision"], {})["files"], {},
                                   "an empty member workspace is valid")
                            self.request_turn(self.peer, empty_peer[0], 1)
                            self.wait_offset(completed + 2, worker)
                            self.check_request(requests[-1], {}, self.primary_files | {
                                f"previous-{name}": value for name, value in self.peer_files.items()
                            }, previous=peer_pair[1])
                            self.check_local()
                finally:
                    browser.close()
        print("Stateless workspace browser contract passed across six runtimes and two members")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / (
        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store"
    ))
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18912)
    parser.add_argument("--demo-port", type=int, default=18913)
    parser.add_argument("--peer-port", type=int, default=18914)
    parser.add_argument("--browser-channel")
    parser.add_argument("--runtime", action="append", default=[], metavar="NAME=EXECUTABLE")
    args = parser.parse_args()
    ports = {args.store_port, args.demo_port, args.peer_port}
    if len(ports) != 3 or any(port < 1 or port > 65535 for port in ports):
        parser.error("choose three distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error("build or provide an executable Agent Store distribution")
    runtime_paths = {}
    for value in args.runtime:
        name, separator, command = value.partition("=")
        executable = shutil.which(os.path.expanduser(command)) if separator else None
        if name not in RUNTIME_LABELS or name == "nanobot" or name in runtime_paths or executable is None:
            parser.error(f"invalid runtime mapping: {value}")
        runtime_paths[name] = Path(executable).absolute()
    missing = set(RUNTIME_LABELS) - {"nanobot", *runtime_paths}
    if missing:
        parser.error(f"provide launchers for {', '.join(sorted(missing))}")
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-stateless-workspace-"))
    contract = StatelessWorkspaceContract(args, runtime_paths, logs)
    try:
        with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(logs / "trace.jsonl")}):
            contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError, PlaywrightError) as error:
        print(f"Stateless workspace contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
