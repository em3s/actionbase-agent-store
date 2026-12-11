#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Compare stock PicoClaw native session continuation with Actionbase checkpoints."""

import argparse
from contextlib import ExitStack, contextmanager
from copy import copy
from pathlib import Path
import json
import os
import subprocess
import signal
import time
from secrets import token_hex
from tempfile import TemporaryDirectory, mkdtemp
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import expect as browser_expect, sync_playwright

from immutable_edge import expect
from kafka_relay import eventually
from native_nanobot_browser import NativeNanobotBrowserContract, TOKEN_ENV, completion, tool_call, wire
from nanobot_web import REPO
from stateless_workspace import WorkspaceStore, actionbase_json, model_fixture

FORMAT = "picoclaw-0.3.1-snapshot-v1"
SESSION = "agent:main:direct:demo"
CALL_ID = "fixture-native-pico-read"
WRITE_ID = "fixture-native-pico-write"
WRITE_REPLY = "The managed receipt was saved."
RECEIPT = "This synthetic fixture recorded a managed write.\n"
FIRST = "Read the fixture profile once."
FOLLOW = "Continue using the result from the earlier native tool."
FIRST_REPLY = "The profile was read."
FOLLOW_REPLY = "The exact historical tool result is available."


def native_evidence(messages, fact, expected_result=None, *, name="read_file", identity=CALL_ID):
    reads = [row for row in messages if row["role"] == "tool" and row.get("tool_call_id") == identity]
    assert len(reads) == 1, "restoration must contain exactly one historical read result"
    result = reads[0]["content"]
    assert fact in result, "the exact source fact belongs to the historical tool result"
    if expected_result is not None:
        assert result == expected_result, "the historical result bytes changed"
    ordinary = [row for row in messages if row is not reads[0]]
    assert fact not in wire(ordinary), "the source fact must not be resent in ordinary prompt text"
    calls = [call for row in messages if row["role"] == "assistant" for call in row.get("tool_calls") or []
             if call["id"] == identity]
    assert len(calls) == 1, "the historical assistant call must retain its original ID"
    assert calls[0]["function"]["name"] == name, calls
    assert json.loads(calls[0]["function"]["arguments"]) == {"path": "USER.md"}, calls
    return result


def stock_config(root, provider, *, threshold=100):
    workspace = root / "workspace"
    workspace.mkdir()
    (workspace / "AGENT.md").write_text("---\ntools: [read_file]\n---\n", encoding="utf-8")
    config = root / "config.json"
    config.write_text(wire({
        "version": 0,
        "agents": {"defaults": {
            "workspace": str(workspace), "model_name": "demo-model", "restrict_to_workspace": True,
            "context_window": 131072, "max_tokens": 1024, "summarize_message_threshold": threshold,
        }},
        "model_list": [{"model_name": "demo-model", "provider": "openai", "model": "demo-model",
                        "api_base": provider["ACTIONBASE_DEMO_API_BASE"],
                        "api_key": provider["ACTIONBASE_DEMO_API_KEY"]}],
    }), encoding="utf-8")
    return workspace, {"HOME": str(root), "PATH": os.defpath, "PICOCLAW_CONFIG": str(config)}


def pinned_runtime(executable, *, runner):
    fact = "synthetic-native-tool-only-fact"
    results = []

    def respond(request):
        messages = request["messages"]
        user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
        if user == FOLLOW:
            native_evidence(messages, fact, results[0])
            return completion(FOLLOW_REPLY)
        assert user == FIRST, user
        tool = next((row for row in messages if row["role"] == "tool"), None)
        if tool is None:
            return tool_call(CALL_ID, "read_file", {"path": "USER.md"})
        assert fact in tool["content"], "native read did not return the seeded profile"
        results.append(tool["content"])
        return completion(FIRST_REPLY)

    with TemporaryDirectory(prefix="picoclaw-native-fixture-") as directory, model_fixture(respond) as (provider, requests):
        root = Path(directory)
        workspace, env = stock_config(root, provider)
        source = workspace / "USER.md"
        source.write_text(fact + "\n", encoding="utf-8")
        state = None
        for prompt, reply in ((FIRST, FIRST_REPLY), (FOLLOW, FOLLOW_REPLY)):
            command = [str(executable)]
            stdin = None
            if runner:
                stdin = wire({"message": prompt, "prior": state})
            else:
                command += ["--no-color", "agent", "--session", SESSION, "--message", prompt]
            run = subprocess.run(command, input=stdin, cwd=workspace, env=env, capture_output=True, text=True, timeout=30)
            assert run.returncode == 0, run.stderr[-3000:]
            if runner:
                record = json.loads(run.stdout)
                assert record["reply"] == reply, record
                state = record["state"]
                assert state["format"] == FORMAT
                native_evidence(state["messages"], fact, results[0])
                assert not (workspace / "sessions").exists(), "one-shot runner created a local session directory"
            else:
                assert reply in run.stdout, run.stdout[-1000:]
            source.unlink(missing_ok=True)
        assert len(requests) == 3 and len(results) == 1, "the follow-up must not run a tool again"
    return results[0]



def verify_compaction(stock, runner):
    prompts = ("Oldest ordinary prompt.", "First retained prompt.", "Last retained prompt.")
    replies = ("Oldest ordinary reply.", "First retained reply.", "Last retained reply.")
    summary = "Fixture summary of the evicted oldest turn."
    after = "Use the compacted native state."
    expected_tail = [("user", prompts[1]), ("assistant", replies[1]), ("user", prompts[2]), ("assistant", replies[2])]

    def exercise(executable, *, one_shot):
        tails = []

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user.startswith("Provide a concise summary of this conversation segment"):
                expect(prompts[0] in user and replies[0] in user, True, "native summarizer receives the evicted prefix")
                expect(any(text in user for text in (*prompts[1:], *replies[1:])), False, "native summarizer excludes the retained tail")
                return completion(summary)
            if user == after:
                expect(any(summary in row["content"] for row in messages if row["role"] == "system"),
                       True, "fresh provider rehydrates the exact native summary")
                tails.append([(row["role"], row["content"]) for row in messages if row["role"] != "system"][:-1])
                return completion(FOLLOW_REPLY)
            return completion(dict(zip(prompts, replies, strict=True))[user])

        with TemporaryDirectory(prefix="picoclaw-compact-fixture-") as directory, model_fixture(respond) as (provider, requests):
            root = Path(directory)
            workspace, env = stock_config(root, provider, threshold=4)
            env["TMPDIR"] = str(root)
            def keep_restored_tail():
                path = Path(env["PICOCLAW_CONFIG"])
                config = json.loads(path.read_text())
                config["agents"]["defaults"]["summarize_message_threshold"] = 100
                path.write_text(wire(config), encoding="utf-8")

            if one_shot:
                state = None
                for prompt in (*prompts, after):
                    if prompt == after:
                        keep_restored_tail()
                    run = subprocess.run([str(executable)], input=wire({"message": prompt, "prior": state}),
                                         cwd=workspace, env=env, capture_output=True, text=True, timeout=30, check=True)
                    state = json.loads(run.stdout)["state"]
                    if prompt == prompts[-1]:
                        expect(state["summary"], summary, "runner exports native summarization before exit")
                        expect([(row["role"], row["content"]) for row in state["messages"]],
                               expected_tail, "runner exports the complete retained tail")
            else:
                command = [str(executable), "--no-color", "agent", "--session", SESSION]
                with subprocess.Popen(command, cwd=workspace, env=env, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL, text=True) as stock_process:
                    try:
                        stock_process.stdin.write("\n".join(prompts) + "\n")
                        stock_process.stdin.flush()
                        deadline = time.monotonic() + 15
                        while not any(summary in path.read_text(errors="replace")
                                      for path in (workspace / "sessions").rglob("*") if path.is_file()):
                            assert time.monotonic() < deadline, "stock interactive agent did not persist its background summary"
                            time.sleep(0.05)
                        stock_process.stdin.write("exit\n")
                        stock_process.stdin.flush()
                        assert stock_process.wait(timeout=15) == 0
                    finally:
                        if stock_process.poll() is None:
                            stock_process.kill()
                keep_restored_tail()
                output = subprocess.run([*command, "--message", after], cwd=workspace, env=env,
                                        capture_output=True, text=True, timeout=30, check=True)
                assert FOLLOW_REPLY in output.stdout
        expect(tails, [expected_tail], "fresh native request contains the exact retained tail only")
        return tails

    expect(exercise(stock, one_shot=False), exercise(runner, one_shot=True),
           "pin, compact and resume exactly the stock retained history")
    print("Stock and native runner resumed the exact compacted summary and retained tail.")


class PicoBrowser(NativeNanobotBrowserContract):
    def __init__(self, args, logs):
        super().__init__(args, logs)
        self.runtime = "picoclaw"
        self.runner = args.runner.resolve()
        self.peer = copy(self)
        self.peer.member += 1
        self.peer.demo_port = args.peer_port
        self.peer.demo_url = f"http://127.0.0.1:{args.peer_port}"
        self.peer.logs = logs / "peer"

    @contextmanager
    def demo(self, phase, provider_env, *, tenants=None):
        if tenants is None:
            members = ["--member-id", str(self.member)]
            ready_url = self.demo_url
        else:
            members = [arg for alias, member in tenants.items() for arg in ("--tenant", f"{alias}={member}")]
            ready_url = f"{self.demo_url}/tenants/{next(iter(tenants))}/"
        log_path = self.logs / f"demo-{phase}.log"
        with log_path.open("wb") as log:
            command = ["uv", "run", "--no-env-file", "examples/nanobot_web.py", "--base-url", self.base_url,
                       "--port", str(self.demo_port), *members, "--native-runtime", "picoclaw",
                       "--runtime", f"picoclaw={self.runner}"]
            process = subprocess.Popen(command, cwd=REPO, env={**os.environ, **provider_env}, stdout=log,
                                       stderr=log, start_new_session=True)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"demo exited before startup; see {log_path}")
                    try:
                        with urlopen(ready_url, timeout=2) as response:
                            return response.status == 200
                    except (URLError, TimeoutError):
                        return False

                eventually("native PicoClaw demo startup", ready)
                yield
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()

    def read_checkpoint(self, member, row, *, authorized=True):
        query = urlencode({"runtime": "picoclaw", "format": FORMAT,
                           "throughTurn": row["turn"], "eventId": row["eventId"]})
        url = f"{self.base_url}/agent-store/internal/v1/sessions/{member}/checkpoint?{query}"
        headers = {"Authorization": f"Bearer {self.session_token}"} if authorized else {}
        try:
            response = urlopen(Request(url, headers=headers), timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, 200 if authorized else 401, "private checkpoint authorization")
            if not authorized:
                return None
            checkpoint = json.load(response)
        expect((checkpoint["format"], checkpoint["eventId"]), (FORMAT, row["eventId"]), "checkpoint provenance")
        return checkpoint["state"]

    def run_browser(self, *, shared):
        labels = ("alpha", "beta")
        facts = {label: f"native-tool-only-{token_hex(12)}" for label in labels}
        writes = {f"Save one managed fixture receipt. [{label}]": label for label in labels}
        first = {f"{FIRST} [{label}]": label for label in labels}
        follow = {f"{FOLLOW} [{label}]": label for label in labels}
        results = {}
        summary_segments = []
        summary = f"private-native-summary-{token_hex(12)}"
        filler = {f"Compaction fixture turn {index}.": f"Compaction fixture reply {index}."
                  for index in range(1, 7)}
        after_compaction = "Resume exactly the compacted native state."
        compact_reply = "The persisted summary and retained tail match."
        expected_tail = [(role, value) for prompt, reply in list(filler.items())[-2:]
                         for role, value in (("user", prompt), ("assistant", reply))]
        read_id, write_id = CALL_ID, WRITE_ID
        offset = 0
        displays = {}

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user.startswith("Provide a concise summary of this conversation segment"):
                expect(shared, False, "compaction is checked on the standalone topology")
                expect(any(prompt in user for prompt in list(filler)[-2:]), False,
                       "the real native summarizer excludes the retained tail")
                summary_segments.append(user)
                return completion(f"Fixture partial summary {len(summary_segments)}")
            if user.startswith("Merge these two conversation summaries"):
                expect(len(summary_segments), 2, "the stock split compaction runs on both native prefix segments")
                expect(any(list(filler)[0] in part for part in summary_segments), True,
                       "the summarizer sees the evicted prefix")
                expect(all(f"Fixture partial summary {index}" in user for index in (1, 2)), True,
                       "the stock merge receives both generated partial summaries")
                return completion(summary)
            if user in filler:
                return completion(filler[user])
            if user == after_compaction:
                system = [row["content"] for row in messages if row["role"] == "system"]
                expect(any("CONTEXT_SUMMARY" in text and summary in text for text in system), True,
                       "fresh native owner receives exact stored summary in native system context")
                expect([(row["role"], row["content"]) for row in messages if row["role"] != "system"][:-1],
                       expected_tail, "fresh native owner receives only the exact retained tail")
                expect(any(fact in wire(messages) for fact in facts.values()), False,
                       "compaction evicts old tool results and preserves member isolation")
                return completion(compact_reply)
            if user in follow:
                label = follow[user]
                native_evidence(messages, facts[label], results[label], name="mcp_demo_read_file", identity=read_id)
                expect(any(fact in wire(messages) for key, fact in facts.items() if key != label),
                       False, "native owner receives only its member's tool state")
                return completion(FOLLOW_REPLY)
            if user in writes:
                receipt = [row for row in messages if row["role"] == "tool" and row.get("tool_call_id") == write_id]
                if not receipt:
                    return tool_call(WRITE_ID, "write_file", {"path": "memory/MEMORY.md", "content": RECEIPT})
                expect(len(receipt), 1, "exactly one native managed write result")
                return completion(WRITE_REPLY)
            label = first[user]
            reads = [row for row in messages if row["role"] == "tool" and row.get("tool_call_id") == read_id]
            if not reads:
                return tool_call(CALL_ID, "read_file", {"path": "USER.md"})
            expect(len(reads), 1, "exactly one native tool result")
            results[label] = reads[0]["content"]
            expect(facts[label] in results[label], True, "real tool returned the member's source file")
            return completion(FIRST_REPLY)

        def submit(page, client, prompt, reply):
            page.locator("#runtime").select_option("picoclaw")
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(prompt)
            with page.expect_response(f"{client.demo_url}/api/turns", timeout=60_000) as exchange:
                page.locator("#message").press("Enter")
            response = exchange.value
            expect(response.status, 202, f"PicoClaw browser turn accepted ({response.text() if response.status != 202 else ''})")
            browser_expect(page.locator(".message-body").last).to_have_text(reply)
            return response.json()

        def inspect_public(client, page, through):
            rows = self.rows(client, through)
            public = wire([rows, actionbase_json(client.demo_url, "/api/state"), client.trace(),
                           self.cache("inspect", member=client.member)])
            for fact in (*facts.values(), self.session_token, summary):
                expect(fact in public, False, "public responses, graph, hot stream and trace omit native checkpoint data")
                browser_expect(page.locator("body")).not_to_contain_text(fact)
            expect(any(identity in wire(rows) for identity in (read_id, write_id)), False,
                   "public turn history omits native call identities")
            return rows

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "picoclaw-native", batch_size=16) as (worker, _), model_fixture(respond) as (provider, requests):
            env = {**provider, TOKEN_ENV: self.session_token, "HOME": str(self.home), "TMPDIR": str(self.scratch),
                   "UV_CACHE_DIR": subprocess.check_output(["uv", "cache", "dir"], text=True).strip()}
            with sync_playwright() as playwright, ExitStack() as resources:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                resources.callback(browser.close)
                for phase, reply in (("prepare", FIRST_REPLY), ("restore", FOLLOW_REPLY)):
                    with self.process(phase, self.initial_group, extra_env=self.external), ExitStack() as demos:
                        clients = self.scope(demos, phase, env, shared=shared, peer=True)
                        for label, client in zip(labels, clients, strict=True):
                            workspace = WorkspaceStore(self.base_url, client.member)
                            write = next(prompt for prompt, name in writes.items() if name == label)
                            first_prompt = next(prompt for prompt, name in first.items() if name == label)
                            follow_prompt = next(prompt for prompt, name in follow.items() if name == label)
                            display = (write, WRITE_REPLY, first_prompt, FIRST_REPLY)
                            if phase == "prepare":
                                workspace.replace(0, {"USER.md": facts[label] + "\n"})
                            with browser.new_context() as context:
                                page = context.new_page()
                                page.goto(f"{client.demo_url}/", wait_until="domcontentloaded")
                                client.transcript(page, () if phase == "prepare" else display)
                                if phase == "prepare":
                                    receipt = submit(page, client, write, WRITE_REPLY)
                                    expect(receipt["workspaceRevision"], 2, "a managed native write returns its committed revision")
                                    offset += 1
                                    self.wait_offset(offset, worker)
                                    expect(workspace.read(), {"revision": 2, "files": {"USER.md": facts[label] + "\n", "MEMORY.md": RECEIPT}},
                                           "the native write preserves the existing managed profile")
                                    prompt, turn = first_prompt, 2
                                else:
                                    prompt, turn = follow_prompt, 3
                                    display += (prompt, reply)
                                expect("workspaceRevision" in submit(page, client, prompt, reply), False, "read and recall do not write workspace")
                                offset += 1
                                self.wait_offset(offset, worker)
                                client.transcript(page, display)
                                row = self.rows(client, turn)[-1]
                                self.read_checkpoint(client.member, row, authorized=False)
                                state = self.read_checkpoint(client.member, row)
                                expect(state["format"], FORMAT, "the private payload is the native snapshot")
                                native_evidence(state["messages"], facts[label], results[label], name="mcp_demo_read_file", identity=read_id)
                                if phase == "prepare":
                                    workspace.replace(2, {"MEMORY.md": RECEIPT})
                                expect(workspace.read(), {"revision": 3, "files": {"MEMORY.md": RECEIPT}},
                                       "the receipt remains and the source fact is removed")
                                inspect_public(client, page, turn)
                                displays[label] = tuple(page.locator(".message-body").all_inner_texts())
                                if phase == "prepare":
                                    expect(self.cache("clear", member=client.member), 1, "remove the exact fixture member's hot stream")
                expect(len(requests), 10, "each follow-up uses one model call without rerunning the tool")
                if not shared:
                    with self.process("compact", self.initial_group, extra_env=self.external), self.demo("compact", env):
                        with browser.new_context() as context:
                            page = context.new_page()
                            page.goto(f"{self.demo_url}/", wait_until="domcontentloaded")
                            self.transcript(page, displays["alpha"])
                            for turn, (prompt, reply) in enumerate(filler.items(), start=4):
                                submit(page, self, prompt, reply)
                                offset += 1
                                self.wait_offset(offset, worker)
                            row = inspect_public(self, page, turn)[-1]
                            checkpoint = self.read_checkpoint(self.member, row)
                            expect(checkpoint["summary"], summary, "actual native summary is durably stored")
                            expect([(row["role"], row["content"]) for row in checkpoint["messages"]], expected_tail,
                                   "durable snapshot contains only the stock retained tail")
                            expect(self.cache("clear", member=self.member), 1, "clear the compacted member's Redis stream")
                    with self.process("compact-restore", self.initial_group, extra_env=self.external), self.demo("compact-restore", env):
                        with browser.new_context() as context:
                            page = context.new_page()
                            page.goto(f"{self.demo_url}/", wait_until="domcontentloaded")
                            before = (*displays["alpha"], *(part for pair in filler.items() for part in pair))
                            self.transcript(page, before)
                            submit(page, self, after_compaction, compact_reply)
                            offset += 1
                            self.wait_offset(offset, worker)
                            self.transcript(page, (*before, after_compaction, compact_reply))
                            row = inspect_public(self, page, turn + 1)[-1]
                            expect(self.read_checkpoint(self.member, row)["summary"], summary,
                                   "cold continuation retains the native summary")
                            expect(actionbase_json(self.base_url, f"/agent-store/v1/conversations/{self.peer.member}/head"),
                                   {"throughTurn": 3}, "peer member remains untouched during compaction and recovery")
                    expect(len(requests), 20, "six compaction inputs, two native summary segments, one merge, and one cold recall")

        for directory in (self.home, self.scratch):
            expect([path for path in directory.rglob("*") if path.is_file() and path.suffix != ".lock"],
                   [], "no retained local session files after request cleanup")
        for path in self.logs.rglob("*.log"):
            lines = path.read_text(errors="replace")
            expect(any(marker in lines for marker in (*facts.values(), self.session_token, summary)), False,
                   "process logs omit private native facts and the session credential")
        return displays


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", required=True, type=Path, help="Pinned stock PicoClaw v0.3.1 executable")
    parser.add_argument("--runner", type=Path, help="Request-scoped native PicoClaw runner executable")
    parser.add_argument("--browser", action="store_true", help="Also run both real browser layouts")
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29497)
    parser.add_argument("--demo-port", type=int, default=29498)
    parser.add_argument("--peer-port", type=int, default=29499)
    parser.add_argument("--browser-channel")
    args = parser.parse_args()
    if args.browser and (not args.runner or not args.kafka_bin):
        parser.error("--browser requires --runner and --kafka-bin")
    if args.browser:
        ports = {args.store_port, args.demo_port, args.peer_port}
        if len(ports) != 3 or any(not 1 <= port <= 65535 for port in ports):
            parser.error("choose three distinct ports between 1 and 65535")
        for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
            if not os.getenv(key):
                parser.error(f"set {key} to the associated test service")
    stock = pinned_runtime(args.stock.resolve(), runner=False)
    print("Stock PicoClaw resumed a native tool result after source removal.")
    if args.runner:
        candidate = pinned_runtime(args.runner.resolve(), runner=True)
        assert candidate == stock, "request-scoped runtime changed the stock native read output"
        print("Fresh PicoClaw native runner reproduced the stock continuation.")
        verify_compaction(args.stock.resolve(), args.runner.resolve())
    if args.browser:
        logs = Path(mkdtemp(prefix="agent-store-native-picoclaw-browser-"))
        print(f"Logs: {logs}", flush=True)
        displays = []
        for mode in ("standalone", "shared"):
            folder = logs / mode
            folder.mkdir()
            with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(folder / "trace.jsonl")}):
                displays.append(PicoBrowser(args, folder).run_browser(shared=mode == "shared"))
        expect(displays[1], displays[0], "both members see the same display trajectory in standalone and shared modes")
        print("PicoClaw browser native continuation passed standalone and shared layouts.")


if __name__ == "__main__":
    main()
