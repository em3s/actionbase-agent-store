#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Prove that a fresh nanobot process restores native tool history through Actionbase."""

import argparse
from contextlib import ExitStack
from copy import copy
import json
import os
from pathlib import Path
import re
from secrets import token_hex, token_urlsafe
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from immutable_edge import expect
from nanobot_web import NanobotBrowserContract, REPO
from stateless_workspace import WorkspaceStore, actionbase_json, model_fixture


TOKEN_ENV = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
FORMAT = "nanobot-0.5.0-completed-v1"
RECEIPT = "This fixture recorded one managed write.\n"
FIRST_REPLY = "The fixture recorded a receipt."
NATIVE_REPLY = "The exact prior native tool result was recovered."
FLAT_REPLY = "The display conversation contains no prior tool result."
READ_ID = "fixture_native_read"
WRITE_ID = "fixture_native_receipt"
LABELS = ("report", "list")


def completion(text):
    return {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": text}}


def tool_call(identity, name, arguments):
    return {"index": 0, "finish_reason": "tool_calls", "message": {"role": "assistant", "content": None,
        "tool_calls": [{"id": identity, "type": "function",
                        "function": {"name": name, "arguments": json.dumps(arguments)}}],
    }}


def wire(value):
    return json.dumps(value, ensure_ascii=False)


class NativeNanobotBrowserContract(NanobotBrowserContract):
    def __init__(self, args, logs):
        super().__init__(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.store_port,
                         args.demo_port, args.browser_channel, "nanobot", {}, logs)
        self.peer = copy(self)
        self.peer.member += 1
        self.peer.demo_port = args.peer_port
        self.peer.demo_url = f"http://127.0.0.1:{args.peer_port}"
        self.peer.logs = logs / "peer"
        self.peer.logs.mkdir()
        self.session_token = token_urlsafe(32)
        self.external[TOKEN_ENV] = self.session_token
        self.scratch = logs / "scratch"
        self.scratch.mkdir()
        self.home = logs / "home"
        self.home.mkdir()

    def scope(self, stack, name, env, *, shared, peer):
        if shared:
            stack.enter_context(self.demo(name, env, tenants={"alpha": self.member, "beta": self.peer.member}))
            clients = (copy(self), copy(self.peer))
            for client, route in zip(clients, ("alpha", "beta"), strict=True):
                client.demo_url = f"{self.demo_url}/tenants/{route}"
            return clients
        stack.enter_context(self.demo(name, env))
        if peer:
            stack.enter_context(self.peer.demo(name, env))
            return self, self.peer
        return (self,)

    def rows(self, client, through):
        path = f"/agent-store/v1/conversations/{client.member}/turns?limit={through}&throughTurn={through}"
        rows = actionbase_json(self.base_url, path)["turns"]
        self.expect_graph_turns(client.member, [{**row, "turnNumber": row["turn"]} for row in rows])
        return rows

    def checkpoint(self, client, row, status, *, authenticated=True):
        query = urlencode({"runtime": "nanobot", "format": FORMAT, "throughTurn": row["turn"],
                           "eventId": row["eventId"]})
        headers = {"Authorization": f"Bearer {self.session_token}"} if authenticated else {}
        path = f"/agent-store/internal/v1/sessions/{client.member}/checkpoint?{query}"
        try:
            response = urlopen(Request(self.base_url + path, headers=headers), timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, status, "private checkpoint status")
            return json.load(response) if status == 200 else None

    def run_layout(self, mode):
        native = mode != "flat"
        shared = mode == "shared"
        labels = LABELS if native else LABELS[:1]
        facts = {label: f"private-native-{label}-{token_hex(12)}" for label in labels}
        first = {f"Read the fixture token and leave a receipt for {label}.": label for label in labels}
        follow = {f"Use the earlier native result for {label}.": label for label in labels}
        results_by_label = {}
        visits = dict.fromkeys(labels, 0)
        offset = 0

        def historical(messages):
            rows = [row for row in messages if row["role"] == "tool"]
            return {row.get("tool_call_id"): row.get("content") for row in rows}

        def check_history(messages, label):
            fact = facts[label]
            evidence = historical(messages)
            expect(list(evidence), [READ_ID, WRITE_ID], "native tool results remain ordered and retain their call identities")
            expect(fact in wire(evidence[READ_ID]), True, "historical native read contains the exact member fact")
            expect("Patch applied" in wire(evidence[WRITE_ID]), True, "historical native patch result survived")
            names = [(call["id"], call["function"]["name"]) for row in messages if row["role"] == "assistant"
                     for call in row.get("tool_calls") or ()]
            expect(names, [(READ_ID, "read_file"), (WRITE_ID, "apply_patch")], "native assistant tool calls survived")
            ordinary = [row for row in messages if row["role"] != "tool" or row.get("tool_call_id") != READ_ID]
            expect(fact in wire(ordinary), False, "fact only appears in its historical native tool result")
            expect(any(other in wire(messages) for name, other in facts.items() if name != label), False,
                   "the model receives no other member's private fact")

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user in follow:
                label = follow[user]
                visits[label] += 1
                if native:
                    check_history(messages, label)
                    results_by_label[label] = tuple(historical(messages))
                    return completion(NATIVE_REPLY)
                expect(historical(messages), {}, "flat continuation receives no historic tool results")
                expect(facts[label] in wire(messages), False, "workspace deletion removes the fact from the flat input")
                return completion(FLAT_REPLY)
            if user not in first:
                raise AssertionError("A nonresumable conversation invoked the model")
            evidence = historical(messages)
            if WRITE_ID in evidence:
                expect("Patch applied" in wire(evidence[WRITE_ID]), True, "native patch completed")
                return completion(FIRST_REPLY)
            if READ_ID in evidence:
                expect(facts[first[user]] in wire(evidence[READ_ID]), True, "first native read obtains the actual workspace fact")
                return tool_call(WRITE_ID, "apply_patch", {"edits": [{"path": "memory/MEMORY.md", "action": "add", "new_text": RECEIPT}]})
            return tool_call(READ_ID, "read_file", {"path": "USER.md"})

        def open_page(page, client):
            page.goto(f"{client.demo_url}/", wait_until="domcontentloaded")
            browser_expect(page.locator("#member")).to_have_text(f"Member {client.member}")

        def submit(page, client, text, status=202):
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(text)
            with page.expect_response(f"{client.demo_url}/api/turns") as exchange:
                page.locator("#message").press("Enter")
            response = exchange.value
            expect(response.status, status, "browser turn result")
            return response.json()

        def no_private_data(client, page, through):
            state = actionbase_json(client.demo_url, "/api/state")
            public = wire([state, self.rows(client, through), self.cache("inspect", member=client.member), client.trace()])
            for marker in (*facts.values(), self.session_token):
                expect(marker in public, False, "public API, graph, Redis, and trace omit private checkpoint data")
                browser_expect(page.locator("body")).not_to_contain_text(marker)
            for identity in (READ_ID, WRITE_ID):
                expect(identity in wire(state["turns"]), False, "browser history only contains display messages")

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with patch.dict(os.environ), self.worker(self.token, "continuation", batch_size=16) as (worker, _), model_fixture(respond) as (provider_env, requests):
            os.environ.pop(TOKEN_ENV, None)
            env = {**provider_env, "HOME": str(self.home), "TMPDIR": str(self.scratch),
                   "UV_CACHE_DIR": subprocess.check_output(["uv", "cache", "dir"], text=True).strip()}
            if native:
                env[TOKEN_ENV] = self.session_token
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    pages = [browser.new_context().new_page() for _ in labels]
                    with self.process("prepare", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        clients = self.scope(demos, "prepare", env, shared=shared, peer=native)
                        for label, page, client, prompt in zip(labels, pages, clients, first, strict=True):
                            workspace = WorkspaceStore(self.base_url, client.member)
                            workspace.replace(0, {"USER.md": facts[label] + "\n"})
                            open_page(page, client)
                            expect(submit(page, client, prompt)["workspaceRevision"], 2, "first tool sequence records one write")
                            offset += 1
                            self.wait_offset(offset, worker)
                            client.transcript(page, (prompt, FIRST_REPLY))
                            row = self.rows(client, 1)[0]
                            self.checkpoint(client, row, 401, authenticated=False)
                            saved = self.checkpoint(client, row, 200 if native else 409)
                            if native:
                                expect((saved["eventId"], saved["format"]), (row["eventId"], FORMAT), "private record matches durable event provenance")
                                check_history(saved["state"]["messages"], label)
                            expect(workspace.read(), {"revision": 2, "files": {"USER.md": facts[label] + "\n", "MEMORY.md": RECEIPT}},
                                   "managed receipt was written exactly once")
                            expect(workspace.replace(2, {"MEMORY.md": RECEIPT}), {"revision": 3, "files": {"MEMORY.md": RECEIPT}},
                                   "remove the fact from the Actionbase workspace before follow-up")
                            no_private_data(client, page, 1)
                            expect(self.cache("clear", member=client.member), 1, "clear the exact fixture member's Redis stream")
                        expect(len(requests), 3 * len(labels), "first native tool sequence makes exactly three model calls per member")

                    with self.process("restore", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        clients = self.scope(demos, "restore", env, shared=shared, peer=native)
                        for label, page, client, prompt, subsequent in zip(labels, pages, clients, first, follow, strict=True):
                            open_page(page, client)
                            client.transcript(page, (prompt, FIRST_REPLY))
                            original = self.rows(client, 1)[0]
                            previous = self.checkpoint(client, original, 200 if native else 409)
                            expect("workspaceRevision" in submit(page, client, subsequent), False,
                                   "later turn performs no workspace mutation")
                            offset += 1
                            self.wait_offset(offset, worker)
                            display_reply = NATIVE_REPLY if native else FLAT_REPLY
                            client.transcript(page, (prompt, FIRST_REPLY, subsequent, display_reply))
                            row = self.rows(client, 2)[-1]
                            record = self.checkpoint(client, row, 200 if native else 409)
                            if native:
                                expect(record["state"]["start"], len(previous["state"]["messages"]), "checkpoint exports only the new native suffix")
                                expect([item["role"] for item in record["state"]["messages"]], ["user", "assistant"],
                                       "follow-up commits no repeated native tool calls")
                            snapshot = WorkspaceStore(self.base_url, client.member).read()
                            expect(snapshot, {"revision": 3, "files": {"MEMORY.md": RECEIPT}}, "receipt and revision are unchanged")
                            events = [event for turn in client.trace(2)["turns"] for event in turn["events"]]
                            expect(any(event["action"] == "tool.call" for event in events), False, "cold follow-up executes no tool")
                            restoration = [event["detail"] for event in events
                                           if event["action"] == "Restore native nanobot session completed"]
                            expect([(item["mode"], item["restoredTurns"]) for item in restoration],
                                   [("completed-native", 1)] if native else [], "browser trace identifies the exact continuation mode")
                            no_private_data(client, page, 2)
                        expect(visits, dict.fromkeys(labels, 1), "each member resumes in a single model call")
                        expect(len(requests), 4 * len(labels), "the model sees exactly the planned calls")
                        if native:
                            expect(results_by_label, dict.fromkeys(labels, (READ_ID, WRITE_ID)), "both native sessions restore tool results independently")

                    if not native:
                        with self.process("reject-old-history", self.initial_group, extra_env=self.external), ExitStack() as demos:
                            mismatch = {"eventId": f"other-runtime-{self.run_id}", "turnNumber": 1, "payload": {"runtime": "picoclaw",
                                        "messages": [{"role": "user", "content": "A prior turn on another runtime."},
                                                     {"role": "assistant", "content": "Prior reply."}]}}
                            self.write(mismatch, cached=True, member=self.peer.member)
                            offset += 1
                            self.wait_offset(offset, worker)
                            clients = self.scope(demos, "reject-old-history", {**env, TOKEN_ENV: self.session_token}, shared=False, peer=True)
                            for page, client in zip([pages[0], browser.new_context().new_page()], clients, strict=True):
                                open_page(page, client)
                                error = submit(page, client, "Do not silently flatten this legacy conversation.", 409)
                                expect(bool(re.search(r"native|checkpoint|nanobot", error["error"], re.I)), True,
                                       "old history receives an explicit native-continuation conflict")
                                browser_expect(page.locator("#message")).to_have_value("Do not silently flatten this legacy conversation.")
                            expect(len(requests), 4, "legacy and mixed-runtime conflicts never invoke the model")
                            expect(self.end_offset(), offset, "legacy and mixed-runtime conflicts never append")
                finally:
                    browser.close()
        for path in self.logs.rglob("*.log"):
            contents = path.read_text(errors="replace")
            for marker in (*facts.values(), self.session_token):
                expect(marker in contents, False, "process logs exclude private checkpoint values")
        expect(list(self.home.iterdir()), [], "the isolated application home retains no local state")
        expect([path.name for path in self.scratch.iterdir()
                if not (path.is_file() and path.name.startswith("uv-") and path.suffix == ".lock")], [],
               "fresh runtime scratch does not retain local session files")
        return results_by_label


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
    logs = Path(tempfile.mkdtemp(prefix="agent-store-native-nanobot-browser-"))
    try:
        snapshots = {}
        for mode in ("flat", "standalone", "shared"):
            folder = logs / mode
            folder.mkdir()
            with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(folder / "trace.jsonl")}):
                snapshots[mode] = NativeNanobotBrowserContract(args, folder).run_layout(mode)
        expect(snapshots["shared"], snapshots["standalone"], "native continuation matches both browser topologies")
    except (AssertionError, KeyError, OSError, PlaywrightError, ValueError, subprocess.SubprocessError) as error:
        print(f"Native nanobot browser contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Native nanobot browser continuation passed flat control, standalone, and shared layouts\nLogs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
