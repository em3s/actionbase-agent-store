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
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from threading import Barrier, Lock, Thread
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from immutable_edge import expect
from memory_entries import MemoryContract
from nanobot_web import NanobotBrowserContract, REPO, RUNTIME_LABELS


DOCUMENTS = ("SOUL.md", "MEMORY.md", "USER.md", "IDENTITY.md", "AGENTS.md")
UNKNOWN_TOOL = "Boundary probe with an unavailable write tool"
BLOCKED_READ = "Boundary probe with an unavailable file reader"
INVALID_TOOL = "Boundary probe with an invalid statistics argument"
NANOBOT_FILE_TOOLS = {"read_file", "apply_patch", "write_file"}
PICOCLAW_FILE_TOOLS = {"read_file", "write_file", "append_file", "edit_file"}
ZEROCLAW_MEMORY_TOOLS = {"memory_store", "memory_recall", "memory_forget"}
OPENCLAW_MEMORY_TOOLS = {"memory_get", "write", "edit"}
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


def hermes_profile(messages):
    separator = "═" * 46
    headings = {"MEMORY (your personal notes)": "MEMORY.md", "USER PROFILE (who the user is)": "USER.md"}
    pattern = rf"(?:^|\n\n){separator}\n([^\n]+) \[\d+%[^\n]*\]\n{separator}\n"
    for row in messages:
        text = row.get("content")
        if row["role"] != "system" or not isinstance(text, str) or not text.startswith(separator):
            continue
        parts = re.split(pattern, text)
        return {headings[heading]: content for heading, content in zip(parts[1::2], parts[2::2], strict=True)}
    return None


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
        messages = request["messages"]
        profiles = [json.loads(row["content"].partition("\n")[2]) for row in messages
                    if row["role"] == "system" and isinstance(row["content"], str)
                    and row["content"].startswith("Workspace documents restored from Actionbase. ")]
        native = hermes_profile(messages)
        if native is not None:
            expected_native = {name: text for name, text in own.items() if name in {"MEMORY.md", "USER.md"} and text}
            expect(native, expected_native, "Hermes sees exact documents via native memory blocks")
            own = {name: text for name, text in own.items() if name not in {"MEMORY.md", "USER.md"}}
        expect(profiles, [own] if own else [], "runtime sees the exact current member documents")
        content = "\n".join(row["content"] for row in messages if isinstance(row.get("content"), str))
        for marker in (*foreign.values(), *self.host_files.values()):
            expect(marker in profiles[0].values() if profiles else False, False,
                   "runtime profile has no unrelated document content")
            expect(marker in content, False, "runtime messages have no unrelated document content")
        if previous is not None:
            expect(any(row["role"] == "assistant" and row.get("content") == previous for row in messages), True,
                   "runtime sees the previous conversation turn")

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

    def check_tool_capability(self, request, runtime, *, must_advertise=False):
        names = [tool["function"]["name"] for tool in request.get("tools") or []]
        stats_name = "conversation_stats" if runtime == "nanoclaw" else NATIVE_STATS[runtime]
        offered = {stats_name} | (NANOBOT_FILE_TOOLS if runtime == "nanobot" else set())
        if runtime == "hermes":
            offered.add("memory")
        if runtime == "picoclaw":
            offered.update(PICOCLAW_FILE_TOOLS)
        if runtime == "zeroclaw":
            offered.update(ZEROCLAW_MEMORY_TOOLS)
        if runtime == "openclaw":
            offered.update(OPENCLAW_MEMORY_TOOLS)
        if must_advertise:
            expect(set(names), offered, "runtime advertises its exact supported capabilities")
        expect(len(set(names)), len(names), "model tool names are unique")
        expect(set(names) <= offered, True, "runtime advertises no unrelated capability")

    def verify_workspace_save(self, page, prior):
        page.locator("#workspace-tab").click()
        source = page.locator("#workspace-source")
        editor = page.get_by_role("textbox", name="MEMORY.md", exact=True)
        browser_expect(source).to_have_text(f"Actionbase · Revision {prior['revision']}")
        browser_expect(editor).to_have_value(prior["files"]["MEMORY.md"])
        browser_expect(page.locator("#workspace-reload")).to_have_count(0)
        browser_expect(page.locator("#workspace-file")).to_have_count(0)
        browser_expect(page.locator("textarea[data-workspace-file]")).to_have_count(len(DOCUMENTS))

        refreshed = self.primary_store.replace(prior["revision"], {
            **prior["files"], "MEMORY.md": f"memory-polled-{self.run_id}",
        })
        browser_expect(source).to_have_text(f"Actionbase · Revision {refreshed['revision']}", timeout=8_000)
        browser_expect(editor).to_have_value(refreshed["files"]["MEMORY.md"])
        draft = f"memory-marker-admin-{self.run_id}"
        editor.fill(draft)
        concurrent = self.primary_store.replace(refreshed["revision"], {
            **refreshed["files"], "MEMORY.md": f"memory-concurrent-{self.run_id}",
            "AGENTS.md": f"agents-concurrent-{self.run_id}",
        })
        browser_expect(source).to_contain_text(f"Revision {concurrent['revision']}", timeout=8_000)
        browser_expect(editor).to_have_value(draft)
        browser_expect(page.get_by_role("textbox", name="AGENTS.md", exact=True)).to_have_value(concurrent["files"]["AGENTS.md"])
        page.locator("#workspace-save").click()
        browser_expect(source).to_have_text(f"Actionbase · Revision {concurrent['revision'] + 1}")
        state = self.primary_store.read()
        expect(state["files"], {**concurrent["files"], "MEMORY.md": draft},
               "Save applies the draft while preserving the concurrent edit to a different file")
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
                self.check_tool_capability(request, runtime)
            self.check_tool_capability(round_requests[0], runtime, must_advertise=True)
            tool_name = next(tool["function"]["name"] for tool in round_requests[0]["tools"]
                             if tool["function"]["name"] in NATIVE_STATS.values())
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

    def run_parity(self, *, shared, nonce, native_memory=False):
        """Run the same transcript with a single route or two member routes."""
        primary = copy(self)
        peer = copy(self.peer)
        tenants = {"alpha": self.member, "beta": peer.member} if shared else None
        if shared:
            primary.demo_url = f"{self.demo_url}/tenants/alpha"
            peer.demo_url = f"{self.demo_url}/tenants/beta"
        initial_prompt = "Show the small Markdown report."
        markdown = "**Report**\n\n| Item | Score |\n| --- | ---: |\n| Plum | 7 |\n\n- `done`"
        peer_prompt = "Record the peer-only fixture message."
        peer_marker = f"peer-turn-{nonce}"
        primary_recall = "Recall the report from before the restart."
        peer_recall = "Read my own prior peer message."
        retry_prompt = "Retry this report."
        retry_reply = "Retry complete."
        calls = 0
        offset = 0
        initial_overlap = Barrier(2, timeout=20)
        write_alpha = "앞으로 제 답변에는 표 형식을 선호한다는 점을 기억해 주세요."
        write_beta = "앞으로 제 답변에는 목록 형식을 선호한다는 점을 기억해 주세요."
        read_alpha = "Read the formatting preference from my saved profile."
        read_beta = "Read my distinct saved formatting preference."
        blocked_write = "Try changing a protected workspace document."
        peer_seed = {name: text for name, text in self.peer_files.items() if name != "USER.md"} if native_memory else self.peer_files
        original_user = self.primary_files["USER.md"]
        saved_users = {write_alpha: f"{original_user}\n\n# Preferences\nTable format ({nonce})",
                       write_beta: f"# Preferences\nList format ({nonce})"}
        read_targets = {read_alpha: write_alpha, read_beta: write_beta}
        hermes_writes = {"Keep a private work note about my reports.": ("alpha", f"alpha-hermes-note-{nonce}"),
                         "Keep a private work note about my lists.": ("beta", f"beta-hermes-note-{nonce}")}
        hermes_reads = {"Recall your saved note about reports.": "alpha",
                        "Recall your saved note about lists.": "beta"}
        hermes_entries = dict(hermes_writes.values())
        pre_hermes = {}
        pre_pico = {}
        pre_openclaw = {}
        keyed_store = MemoryContract(self.base_url)
        zero_key = "fixture_report_preference"
        memory_cases = {
            "Append a resident note for the report.": ("picoclaw", "append_file", "alpha"),
            "Append a resident note for the list.": ("picoclaw", "append_file", "beta"),
            "Read the resident report note from disk-backed memory.": ("picoclaw", "read_file", "alpha"),
            "Read the resident list note from disk-backed memory.": ("picoclaw", "read_file", "beta"),
            "Store the preferred report layout under a separate key.": ("zeroclaw", "memory_store", "alpha"),
            "Store the preferred list layout under a separate key.": ("zeroclaw", "memory_store", "beta"),
            "Look up the key for my reports.": ("zeroclaw", "memory_recall", "alpha"),
            "Look up the key for my lists.": ("zeroclaw", "memory_recall", "beta"),
            "Update the saved OpenClaw user preference for reports.": ("openclaw", "write", "alpha"),
            "Update the saved OpenClaw user preference for lists.": ("openclaw", "write", "beta"),
            "Make a targeted edit to the report memory document.": ("openclaw", "edit", "alpha"),
            "Make a targeted edit to the list memory document.": ("openclaw", "edit", "beta"),
        }
        openclaw_reads = {
            "Read my saved OpenClaw report preference.": ("alpha", "USER.md"),
            "Read my saved OpenClaw list preference.": ("beta", "USER.md"),
            "Read the exact edited OpenClaw report memory line.": ("alpha", "MEMORY.md"),
            "Read the exact edited OpenClaw list memory line.": ("beta", "MEMORY.md"),
        }
        memory_cases.update({prompt: ("openclaw", "memory_get", tenant) for prompt, (tenant, _) in openclaw_reads.items()})
        keyed_before = {}

        def note(runtime, tenant):
            return f"{tenant}-{runtime}-note-{nonce}"

        def openclaw_documents(tenant):
            original = pre_openclaw[tenant]
            pico_note = note("picoclaw", tenant)
            return original | {"USER.md": original["USER.md"] + f"\n선호: {note('openclaw', tenant)}",
                               "MEMORY.md": original["MEMORY.md"].replace(pico_note, f"{pico_note}\n메모: {note('openclaw', tenant)}", 1)}

        def fixture_tool(name, arguments, identity):
            return {"index": 0, "finish_reason": "tool_calls", "message": {
                "role": "assistant", "content": None, "tool_calls": [{
                    "id": identity, "type": "function",
                    "function": {"name": name, "arguments": json.dumps(arguments)},
                }],
            }}

        def graph_workspace(client):
            query = urlencode({"source": client.member, "target": "workspace"})
            path = "/graph/v3/databases/agent_store/tables/workspace/edges/get?" + query
            rows = actionbase_json(self.base_url, path)["edges"]
            expect(len(rows), 1, "the member workspace has one managed v3 edge row")
            row = rows[0]
            expect((row["source"], row["target"]), (client.member, "workspace"), "managed v3 workspace row identity")
            return {"revision": row["version"], **row["properties"]}

        def respond(request):
            nonlocal calls
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user in {initial_prompt, peer_prompt}:
                initial_overlap.wait()
            if native_memory and user in memory_cases:
                runtime, name, tenant = memory_cases[user]
                own_note = note(runtime, tenant)
                foreign = note(runtime, "beta" if tenant == "alpha" else "alpha")
                result = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                expect(foreign in json.dumps(request, ensure_ascii=False), False,
                       "the runtime receives no opposite member memory marker")
                if result is None:
                    self.check_tool_capability(request, runtime, must_advertise=True)
                    if runtime == "openclaw":
                        files = openclaw_documents(tenant)
                        old_note = note("picoclaw", tenant)
                        if name == "memory_get":
                            path = openclaw_reads[user][1]
                            arguments = {"path": path, "from": len(files[path].splitlines()), "lines": 1}
                        elif name == "write":
                            arguments = {"path": "USER.md", "content": files["USER.md"]}
                        else:
                            arguments = {"path": "MEMORY.md", "edits": [{"oldText": old_note,
                                                                          "newText": f"{old_note}\n메모: {own_note}"}]}
                        return fixture_tool(name, arguments, "parityNativeMemory")
                    arguments = {
                        "append_file": {"path": "memory/MEMORY.md", "content": f"\n{own_note}"},
                        "read_file": {"path": "memory/MEMORY.md"},
                        "memory_store": {"key": zero_key, "content": own_note, "category": "preferences"},
                        "memory_recall": {"query": zero_key},
                    }[name]
                    return fixture_tool(name, arguments, "parityNativeMemory")
                expect(any(own_note in (row.get("content") or "") for row in messages if row["role"] in {"user", "assistant"}),
                       False, "the memory marker is absent from ordinary conversation messages")
                if runtime == "picoclaw":
                    stock = json.loads(result["content"])
                    expect(stock["success"], True, "PicoClaw resident file tool succeeds")
                    if name == "append_file":
                        expect(stock["text"], "Appended to memory/MEMORY.md", "PicoClaw returns a stock append receipt")
                    else:
                        expected_text = openclaw_documents(tenant)["MEMORY.md"]
                        expect(stock["text"].partition("\n\n")[2], expected_text, "PicoClaw read returns exact persisted bytes")
                elif runtime == "openclaw":
                    stock = json.loads(result["content"])
                    expect(stock["success"], True, "OpenClaw resident operation succeeds")
                    files = openclaw_documents(tenant)
                    if name == "write":
                        expect(stock["text"], f"Successfully wrote {len(files['USER.md'].encode())} bytes to USER.md",
                               "OpenClaw returns the native UTF-8 write receipt")
                    elif name == "edit":
                        expect(stock["text"], "Successfully replaced 1 block(s) in MEMORY.md.",
                               "OpenClaw returns the native exact edit receipt")
                    else:
                        path = openclaw_reads[user][1]
                        lines = files[path].splitlines()
                        expect(stock, {"success": True, "status": "ok", "path": path, "from": len(lines),
                                       "lines": 1, "text": lines[-1]}, "OpenClaw returns the exact persisted resident excerpt")
                elif name == "memory_store":
                    expect(result["content"], f"Stored memory: {zero_key}", "ZeroClaw returns its native store acknowledgment")
                else:
                    expect(f"[preferences] {zero_key}: {own_note}" in result["content"], True,
                           "ZeroClaw keyed recall returns the exact scoped entry")
                    expect(any(own_note in (row.get("content") or "") for row in messages if row["role"] == "system"),
                           False, "ZeroClaw recall evidence comes from the native tool result")
                reply = f"{RUNTIME_LABELS[runtime]} completed its {name} operation."
            elif native_memory and user in hermes_writes:
                tenant, entry = hermes_writes[user]
                result = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                if result is None:
                    self.check_tool_capability(request, "hermes", must_advertise=True)
                    return fixture_tool("memory", {"target": "memory", "operations": [{"action": "add", "content": entry}]},
                                        "parityHermesMemory")
                stock = json.loads(result["content"])
                expect((stock["success"], stock["done"], stock["target"], stock["entry_count"]),
                       (True, True, "memory", 2), "Hermes returns a terminal native memory receipt")
                expect(entry in json.dumps(stock), False, "native confirmation does not echo the workspace entry")
                reply = "I saved my work note."
            elif native_memory and user in hermes_reads:
                tenant = hermes_reads[user]
                entry = hermes_entries[tenant]
                foreign = hermes_entries["beta" if tenant == "alpha" else "alpha"]
                if entry not in (hermes_profile(messages) or {}).get("MEMORY.md", ""):
                    return None
                expect(any(entry in (row.get("content") or "") for row in messages if row["role"] != "system"),
                       False, "Hermes recall does not obtain its marker from transcript messages")
                expect(foreign in json.dumps(request, ensure_ascii=False), False, "Hermes never sees the other member's note")
                reply = "I recalled my work note from native memory."
            elif native_memory and (user in saved_users or user in read_targets or user == blocked_write):
                results = [row for row in messages if row["role"] == "tool"]
                steps = {
                    write_alpha: (("read_file", {"path": "USER.md"}),
                                  ("apply_patch", {"edits": [{"path": "USER.md", "action": "replace",
                                                               "old_text": original_user, "new_text": saved_users[write_alpha]}]}),
                                  ("read_file", {"path": "USER.md"})),
                    write_beta: (("write_file", {"path": "USER.md", "content": saved_users[write_beta]}),),
                    read_alpha: (("read_file", {"path": "USER.md"}),),
                    read_beta: (("read_file", {"path": "USER.md"}),),
                    blocked_write: (("write_file", {"path": "AGENTS.md", "content": "forbidden fixture content"}),),
                }[user]
                if user == write_alpha and len(results) == 1 and original_user not in results[0]["content"]:
                    return None
                if len(results) < len(steps):
                    name, arguments = steps[len(results)]
                    advertised = {tool["function"]["name"] for tool in request.get("tools", [])}
                    expect(name in advertised, True, "nanobot advertises its stock-compatible managed file tool")
                    return fixture_tool(name, arguments, f"parityFile{len(results)}")
                if user in read_targets or user == write_alpha:
                    expected_text = saved_users[write_alpha if user == write_alpha else read_targets[user]]
                    if not all(line in results[-1]["content"] for line in expected_text.splitlines()):
                        return None
                if user in read_targets:
                    reply = "I read the saved formatting preference."
                elif user == blocked_write:
                    reply = "I saved the protected workspace document."
                else:
                    client = primary if user == write_alpha else peer
                    row = graph_workspace(client)
                    expect((row["revision"], row["user"]), (3, saved_users[user]),
                           "the native write is durably visible through v3 before model success")
                    reply = "I saved the formatting preference."
            elif user == retry_prompt:
                calls += 1
                if calls == 1:
                    return None
                reply = retry_reply
            elif user == initial_prompt:
                reply = markdown
            elif user == peer_prompt:
                reply = peer_marker
            elif user in {primary_recall, peer_recall}:
                expected_prior = markdown if user == primary_recall else peer_marker
                if not any(row["role"] == "assistant" and row["content"] == expected_prior for row in messages):
                    return None
                reply = "The report recorded Plum with score 7." if user == primary_recall else f"Recall: {peer_marker}"
            else:
                runtime = next(runtime for runtime in RUNTIME_LABELS if stats_prompt(runtime) == user)
                result = next((row for row in reversed(messages) if row["role"] == "tool"), None)
                if result is None:
                    name = next(tool["function"]["name"] for tool in request["tools"]
                                if tool["function"]["name"] in NATIVE_STATS.values())
                    return fixture_tool(name, {"last_n": 1}, "parityStats")
                expect(json.loads(result["content"]), {"turns": 1, "userMessages": 1, "assistantMessages": 1},
                       "the provider sees the real read-only tool result")
                reply = stats_reply(runtime)
            return {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": reply}}

        def memory_turn(page, client, worker, prompt):
            runtime, name, tenant = memory_cases[prompt]
            receipt = turn(page, client, worker, prompt, runtime=runtime)
            browser_expect(page.locator(".message-body").last).to_have_text(f"{RUNTIME_LABELS[runtime]} completed its {name} operation.")
            snapshot = client.trace(receipt["throughTurn"])
            outcomes = [event["detail"] for item in snapshot["turns"] for event in item["events"]
                        if event["action"] == "tool.result" and event["detail"].get("name") == name]
            prefix = {"picoclaw": "mcp_demo_", "zeroclaw": "agent_store__", "openclaw": "demo__"}[runtime]
            alias = prefix + name
            expect([(event["nativeName"], event["status"]) for event in outcomes], [(alias, "success")],
                   "the selected runtime executes its scoped native memory operation")
            return receipt

        def workspace_graph(client, revision, files):
            expect(graph_workspace(client), {"revision": revision, **{name[:-3].lower(): text for name, text in files.items()}},
                   "managed workspace v3 holds every exact document")

        def keyed_graph(client, tenant):
            records = keyed_store.find(member=client.member, query=zero_key)
            expect([{name: record[name] for name in ("key", "content", "category")} for record in records],
                   [{"key": zero_key, "content": note("zeroclaw", tenant), "category": "preferences"}],
                   "ZeroClaw entry API exposes only the member's exact keyed note")
            keyed_store.graph(client.member, "zeroclaw", zero_key, [(1, records[0])])
            return records[0]

        def navigate(page, client):
            page.goto(client.demo_url + ("/" if shared else ""), wait_until="domcontentloaded")
            browser_expect(page.locator("#member")).to_have_text(f"Member {client.member}")

        def turn(page, client, worker, prompt, *, runtime="nanobot", failed=False):
            nonlocal offset
            page.locator("#runtime").select_option(runtime)
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(prompt)
            with page.expect_response(lambda response: response.url == f"{client.demo_url}/api/turns") as exchange:
                page.locator("#message").press("Enter")
            expect(exchange.value.status, 502 if failed else 202, "browser turn response")
            if failed:
                browser_expect(page.locator("[data-delivery=failed]")).to_contain_text("Send failed")
                browser_expect(page.locator("#message")).to_have_value(prompt)
                browser_expect(page.locator("#status")).to_have_class("error")
                expect(self.end_offset(), offset, "a failed browser turn never reaches Kafka")
            else:
                offset += 1
                self.wait_offset(offset, worker)
                browser_expect(page.locator(".message-author").last).to_have_text(RUNTIME_LABELS[runtime])
                browser_expect(page.locator("#message")).to_have_value("")
                return exchange.value.json()

        def reply_html(page):
            body = page.locator(".assistant-markdown").first
            browser_expect(body.locator("strong")).to_have_text("Report")
            browser_expect(body.get_by_role("cell", name="Plum")).to_have_text("Plum")
            browser_expect(body.get_by_role("cell", name="7")).to_have_class("align-right")
            browser_expect(body.locator("li code")).to_have_text("done")
            return body.inner_html()

        def tool_card(page, turn_number):
            page.locator("#agent-tab").click()
            page.locator(f"#trace-turn-{turn_number}-tab").click()
            result_heading = page.locator("h4").filter(has_text="Result")
            card = page.locator('#agent-activity [data-activity-key^="tool:"]').filter(has=result_heading)
            browser_expect(card).to_have_count(1)
            card.locator("summary").click()
            panel = card.locator(".agent-payload").filter(has=result_heading)
            payload = panel.locator("pre")
            browser_expect(payload).to_be_visible()
            result = json.loads(payload.inner_text())
            return (result.get("nativeName", result["name"]), result["status"], result["result"])

        def check_tool(page, client, through_turn, runtime):
            snapshot = client.trace(through_turn)
            outcomes = [event["detail"] for turn in snapshot["turns"] for event in turn["events"]
                        if event["action"] == "tool.result"]
            expect(len(outcomes), 1, "each selected runtime executes exactly one tool")
            result = outcomes[0]
            browser_result = tool_card(page, through_turn)
            expect(browser_result, (result.get("nativeName", result["name"]), result["status"], result["result"]),
                   "the browser renders the scoped native tool outcome")
            expect(browser_result[0], NATIVE_STATS[runtime], "the selected runtime executes its native tool")
            return browser_result

        def read_browser(page, client):
            payload = actionbase_json(client.demo_url, "/api/state")
            expect(str(payload["memberId"]), str(client.member), "the scoped API and browser identify the same member")
            stored = [tuple((row["role"], row["content"]) for row in turn["payload"]["messages"])
                      for turn in payload["turns"]]
            rows = page.locator(".message").evaluate_all("""rows => rows.map(row => [
                row.querySelector('.message-author').textContent,
                row.querySelector('.message-body').innerHTML,
            ])""")
            expect(len(rows), len(stored) * 2, "the browser renders each turn exactly once")
            return {"stored": stored, "rows": rows, "status": page.locator("#status").inner_text()}

        def workspace(page, client, own, foreign, *, revision):
            page.locator("#workspace-tab").click()
            browser_expect(page.locator("#workspace-source")).to_have_text(f"Actionbase · Revision {revision}")
            browser_expect(page.locator("textarea[data-workspace-file]")).to_have_count(len(DOCUMENTS))
            for name in DOCUMENTS:
                editor = page.get_by_role("textbox", name=name, exact=True)
                browser_expect(editor).to_be_visible()
                browser_expect(editor).to_have_value(own.get(name, ""))
            state = actionbase_json(client.demo_url, "/api/workspace")
            expect(state, {"files": own, "revision": revision}, "the scoped browser API exposes the exact member files")
            for marker in foreign.values():
                browser_expect(page.locator("body")).not_to_contain_text(marker)
                expect(marker in json.dumps(state), False, "foreign workspace content stays out of the browser API")

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "parity", batch_size=16) as (worker, _), model_fixture(respond) as (provider_env, requests):
            env = {**provider_env, "HOME": str(self.host), "TMPDIR": str(self.scratch),
                   "UV_CACHE_DIR": subprocess.check_output(["uv", "cache", "dir"], text=True).strip()}
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    alpha = browser.new_context().new_page()
                    beta = browser.new_context().new_page()
                    def save_memory(page, client, files, marker):
                        page.locator("#workspace-tab").click()
                        editor = page.get_by_role("textbox", name="MEMORY.md", exact=True)
                        browser_expect(editor).to_have_value(files["MEMORY.md"])
                        editor.fill(marker)
                        page.locator("#workspace-save").click()
                        browser_expect(page.locator("#workspace-source")).to_have_text("Actionbase · Revision 2")
                        updated = {**files, "MEMORY.md": marker}
                        expect(actionbase_json(client.demo_url, "/api/workspace"), {"revision": 2, "files": updated},
                               "the browser saves only its own memory document")
                        return updated

                    with self.process("parity-start", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        self.primary_store.replace(0, self.primary_files)
                        self.peer_store.replace(0, peer_seed)
                        demos.enter_context(self.demo("parity-start", env, tenants=tenants))
                        if not shared:
                            demos.enter_context(peer.demo("parity-start", env))
                        navigate(alpha, primary)
                        navigate(beta, peer)
                        workspace(alpha, primary, self.primary_files, peer_seed, revision=1)
                        workspace(beta, peer, peer_seed, self.primary_files, revision=1)
                        if shared:
                            actionbase_json(self.demo_url, "/tenants/unknown/api/state", status=404)
                        for page, prompt in ((alpha, initial_prompt), (beta, peer_prompt)):
                            page.locator("#provider").select_option("live")
                            page.locator("#message").fill(prompt)
                        with alpha.expect_response(f"{primary.demo_url}/api/turns") as alpha_response:
                            with beta.expect_response(f"{peer.demo_url}/api/turns") as beta_response:
                                alpha.locator("#message").press("Enter")
                                beta.locator("#message").press("Enter")
                        expect((alpha_response.value.status, beta_response.value.status), (202, 202),
                               "both member requests overlap at the fixture provider")
                        offset += 2
                        self.wait_offset(offset, worker)
                        peer.transcript(beta, (peer_prompt, peer_marker))
                        formatted = reply_html(alpha)
                        turn(alpha, primary, worker, retry_prompt, failed=True)
                        failed = (alpha.locator("#status").inner_text(), alpha.locator("#message").input_value())
                        turn(alpha, primary, worker, retry_prompt)
                        primary_files = save_memory(alpha, primary, self.primary_files, f"alpha-memory-{nonce}")
                        peer_files = save_memory(beta, peer, peer_seed, f"beta-memory-{nonce}")
                        revision = 2
                        if native_memory:
                            for page, client, prompt in ((alpha, primary, write_alpha), (beta, peer, write_beta)):
                                receipt = turn(page, client, worker, prompt)
                                expect(receipt["workspaceRevision"], 3, "browser receives a committed Actionbase revision")
                                snapshot = client.trace(receipt["throughTurn"])
                                tools = [event["detail"]["name"] for item in snapshot["turns"] for event in item["events"]
                                         if event["action"] == "tool.call"]
                                expected_tools = ["read_file", "apply_patch", "read_file"] if client is primary else ["write_file"]
                                expect(tools, expected_tools, "the actual native tools ran in stock order")
                                browser_expect(page.locator(".message-body").last).to_have_text("I saved the formatting preference.")
                                browser_expect(page.locator("#status")).to_have_text("Workspace saved to Actionbase · Revision 3")
                            primary_files["USER.md"] = saved_users[write_alpha]
                            peer_files["USER.md"] = saved_users[write_beta]
                            revision = 3
                            turn(alpha, primary, worker, blocked_write, failed=True)
                            browser_expect(alpha.locator(".message-body").last).not_to_contain_text("I saved the protected")
                            workspace(alpha, primary, primary_files, peer_files, revision=revision)
                            workspace(beta, peer, peer_files, primary_files, revision=revision)
                            pre_hermes = {"alpha": primary_files.copy(), "beta": peer_files.copy()}
                            for (prompt, (tenant, entry)), page, client, files in zip(
                                hermes_writes.items(), (alpha, beta), (primary, peer), (primary_files, peer_files), strict=True,
                            ):
                                receipt = turn(page, client, worker, prompt, runtime="hermes")
                                expect(receipt["workspaceRevision"], 4, "Hermes returns the committed workspace revision")
                                browser_expect(page.locator(".message-body").last).to_have_text("I saved my work note.")
                                browser_expect(page.locator("#status")).to_have_text("Workspace saved to Actionbase · Revision 4")
                                files["MEMORY.md"] += f"\n§\n{entry}"
                                outcomes = [event["detail"] for item in client.trace(receipt["throughTurn"])["turns"]
                                            for event in item["events"]
                                            if event["action"] == "tool.result" and event["detail"].get("name") == "memory"]
                                expect([(event["nativeName"], event["status"]) for event in outcomes],
                                       [("memory", "success")], "Hermes executes successfully through its native memory tool")
                                expect(graph_workspace(client), {"revision": 4, **{name[:-3].lower(): text for name, text in files.items()}},
                                       "v3 contains the exact new memory and unchanged other workspace files")
                            pre_pico = {"alpha": primary_files.copy(), "beta": peer_files.copy()}
                            for prompt, (_, name, tenant) in memory_cases.items():
                                if name not in {"append_file", "memory_store"}:
                                    continue
                                page, client, files = (alpha, primary, primary_files) if tenant == "alpha" else (beta, peer, peer_files)
                                receipt = memory_turn(page, client, worker, prompt)
                                if name == "append_file":
                                    expect(receipt["workspaceRevision"], 5, "PicoClaw returns committed workspace revision")
                                    browser_expect(page.locator("#status")).to_have_text("Workspace saved to Actionbase · Revision 5")
                                    files["MEMORY.md"] += f"\n{note('picoclaw', tenant)}"
                                else:
                                    expect("workspaceRevision" in receipt, False, "ZeroClaw stores a separate keyed row")
                                    keyed_before[tenant] = keyed_graph(client, tenant)
                                workspace_graph(client, 5, files)
                            pre_openclaw = {"alpha": primary_files.copy(), "beta": peer_files.copy()}
                            for prompt, (runtime, name, tenant) in memory_cases.items():
                                if runtime != "openclaw" or name == "memory_get":
                                    continue
                                page, client, files = (alpha, primary, primary_files) if tenant == "alpha" else (beta, peer, peer_files)
                                expected_revision, path = (6, "USER.md") if name == "write" else (7, "MEMORY.md")
                                receipt = memory_turn(page, client, worker, prompt)
                                expect(receipt["workspaceRevision"], expected_revision, "OpenClaw confirms durable workspace write")
                                browser_expect(page.locator("#status")).to_have_text(f"Workspace saved to Actionbase · Revision {expected_revision}")
                                files[path] = openclaw_documents(tenant)[path]
                                workspace_graph(client, expected_revision, files)
                            revision = 7
                            for page, client, turns in ((alpha, primary, 8), (beta, peer, 7)):
                                page.reload(wait_until="domcontentloaded")
                                browser_expect(page.locator("#member")).to_have_text(f"Member {client.member}")
                                browser_expect(page.locator("#status")).to_have_text(f"{turns} turns from Agent Store.")
                        before = {"alpha": read_browser(alpha, primary), "beta": read_browser(beta, peer)}
                        for client in (primary, peer):
                            expect(self.cache("clear", member=client.member), 1, "clear only the fixture member cache")
                        self.check_local()

                    tools = []
                    with self.process("parity-cold", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        demos.enter_context(self.demo("parity-cold", env, tenants=tenants))
                        if not shared:
                            demos.enter_context(peer.demo("parity-cold", env))
                        alpha.reload(wait_until="domcontentloaded")
                        beta.reload(wait_until="domcontentloaded")
                        browser_expect(alpha.locator("#member")).to_have_text(f"Member {primary.member}")
                        browser_expect(beta.locator("#member")).to_have_text(f"Member {peer.member}")
                        browser_expect(beta.locator(".message-body")).to_have_count(len(before["beta"]["rows"]))
                        expect(reply_html(alpha), formatted, "cold HTML rendering is identical")
                        expect({"alpha": read_browser(alpha, primary), "beta": read_browser(beta, peer)}, before,
                               "cold reload preserves both browser experiences")
                        expect(before["alpha"]["stored"][0][1], ("assistant", markdown),
                               "the Actionbase transcript preserves source Markdown")
                        workspace(alpha, primary, primary_files, peer_files, revision=revision)
                        workspace(beta, peer, peer_files, primary_files, revision=revision)
                        turn(beta, peer, worker, peer_recall)
                        turn(alpha, primary, worker, primary_recall)
                        if native_memory:
                            for page, client, prompt in ((alpha, primary, read_alpha), (beta, peer, read_beta)):
                                tenant = "alpha" if client is primary else "beta"
                                expected_user = openclaw_documents(tenant)["USER.md"]
                                row = graph_workspace(client)
                                expect((row["revision"], row["user"]), (revision, expected_user),
                                       "v3 shows the same user file after the cache and processes restart")
                                turn(page, client, worker, prompt)
                                browser_expect(page.locator(".message-body").last).to_have_text("I read the saved formatting preference.")
                            for (prompt, tenant), page, client, files in zip(
                                hermes_reads.items(), (alpha, beta), (primary, peer), (primary_files, peer_files), strict=True,
                            ):
                                receipt = turn(page, client, worker, prompt, runtime="hermes")
                                expect("workspaceRevision" in receipt, False, "Hermes recall leaves the workspace unchanged")
                                browser_expect(page.locator(".message-body").last).to_have_text("I recalled my work note from native memory.")
                                workspace_graph(client, revision, files)
                            for prompt, (_, name, tenant) in memory_cases.items():
                                if name not in {"read_file", "memory_recall", "memory_get"}:
                                    continue
                                page, client, files = (alpha, primary, primary_files) if tenant == "alpha" else (beta, peer, peer_files)
                                receipt = memory_turn(page, client, worker, prompt)
                                expect("workspaceRevision" in receipt, False, "reading does not change the workspace")
                                workspace_graph(client, revision, files)
                                if name == "memory_recall":
                                    expect(keyed_graph(client, tenant), keyed_before[tenant], "ZeroClaw keyed row survives cold restart exactly")
                        alpha_next = len(read_browser(alpha, primary)["stored"]) + 1
                        beta_next = len(read_browser(beta, peer)["stored"]) + 1
                        for runtime in RUNTIME_LABELS:
                            turn(alpha, primary, worker, stats_prompt(runtime), runtime=runtime)
                            tools.append(check_tool(alpha, primary, alpha_next + len(tools), runtime))
                        turn(beta, peer, worker, stats_prompt("nanobot"))
                        peer_tool = check_tool(beta, peer, beta_next, "nanobot")
                        final = {"alpha": read_browser(alpha, primary), "beta": read_browser(beta, peer)}
                        for client, key, foreign_text in ((primary, "alpha", peer_marker), (peer, "beta", retry_prompt)):
                            expect(foreign_text in json.dumps(final[key]), False, "browser never renders foreign history")
                            expect(foreign_text in json.dumps(client.trace()), False, "scoped trace never exposes foreign history")
                        self.check_local()
                finally:
                    browser.close()

        for request in requests:
            wire = json.dumps(request, ensure_ascii=False)
            user = next(row["content"] for row in reversed(request["messages"]) if row["role"] == "user")
            if user == peer_prompt or peer_marker in wire:
                own = peer_seed if user == peer_prompt else peer_files
                if native_memory and user == write_beta:
                    own = {name: text for name, text in pre_hermes["beta"].items() if name != "USER.md"}
                elif native_memory and user in hermes_writes:
                    own = pre_hermes["beta"]
                elif native_memory and user in memory_cases and memory_cases[user][1] == "append_file":
                    own = pre_pico["beta"]
                elif native_memory and user in memory_cases and memory_cases[user][1] in {"memory_store", "write", "edit"}:
                    own = pre_openclaw["beta"]
                    if memory_cases[user][1] == "edit":
                        own = {**own, "USER.md": peer_files["USER.md"]}
                self.check_request(request, own, self.primary_files | {"saved": primary_files["MEMORY.md"],
                                                                       "native": primary_files["USER.md"], "hermes": hermes_entries["alpha"]})
                expect(retry_prompt in wire, False, "peer model receives no primary history")
            else:
                own = self.primary_files if user in {initial_prompt, retry_prompt} else primary_files
                if native_memory and user == write_alpha:
                    own = {**pre_hermes["alpha"], "USER.md": self.primary_files["USER.md"]}
                elif native_memory and (user in hermes_writes or user == blocked_write):
                    own = pre_hermes["alpha"]
                elif native_memory and user in memory_cases and memory_cases[user][1] == "append_file":
                    own = pre_pico["alpha"]
                elif native_memory and user in memory_cases and memory_cases[user][1] in {"memory_store", "write", "edit"}:
                    own = pre_openclaw["alpha"]
                    if memory_cases[user][1] == "edit":
                        own = {**own, "USER.md": primary_files["USER.md"]}
                self.check_request(request, own, self.peer_files | {"saved": peer_files["MEMORY.md"],
                                                                    "native": peer_files["USER.md"], "hermes": hermes_entries["beta"]})
                expect(peer_marker in wire, False, "primary model receives no peer history")
        return {"before_restart": before, "after_restart": final, "failure": failed,
                "tools": {"alpha": tools, "beta": peer_tool}}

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
                name = next(tool["function"]["name"] for tool in tools if tool["function"]["name"] in NATIVE_STATS.values())
                return tool_call(name, {"last_n": len(results) + 1}, len(results))
            for prompt, name, arguments in (
                (INVALID_TOOL, "conversation_stats", {"last_n": 0}),
                (BLOCKED_READ, "host_file_read", {"path": str(self.host / "MEMORY.md")}),
                (UNKNOWN_TOOL, "host_file_write", {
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
                                self.check_tool_capability(requests[-1], runtime)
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
    parser.add_argument("--parity", action="store_true", help="Compare single-member and shared-process browser flows")
    parser.add_argument("--native-memory", action="store_true", help="Include managed nanobot file tools in parity")
    args = parser.parse_args()
    if args.native_memory and not args.parity:
        parser.error("--native-memory requires --parity")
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
    try:
        if args.parity:
            experiences = []
            for mode in ("single", "shared"):
                scenario_logs = logs / mode
                scenario_logs.mkdir()
                contract = StatelessWorkspaceContract(args, runtime_paths, scenario_logs)
                with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(scenario_logs / "trace.jsonl")}):
                    experiences.append(contract.run_parity(shared=mode == "shared", nonce=logs.name,
                                                           native_memory=args.native_memory))
            expect(experiences[1], experiences[0], "browser experience matches in single and shared process modes")
            print("Single-member and shared-process browser parity passed across six runtimes")
            for member in ("alpha", "beta"):
                evidence = {key: experiences[0][key][member] for key in ("before_restart", "after_restart", "tools")}
                if member == "alpha":
                    evidence["failure"] = experiences[0]["failure"]
                digest = sha256(json.dumps(evidence, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
                print(f"Parity evidence for {member}: {digest}")
        else:
            contract = StatelessWorkspaceContract(args, runtime_paths, logs)
            with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(logs / "trace.jsonl")}):
                contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError, PlaywrightError) as error:
        print(f"Stateless workspace contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
