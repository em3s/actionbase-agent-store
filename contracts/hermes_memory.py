#!/usr/bin/env python3
"""Compare stock Hermes memory writes with Actionbase, then verify restart recall."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from workspace_storage import WorkspaceStorageContract

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from claw_adapters.hermes import run_turn, run_workspace_turn
from claw_adapters.provider import ModelError
from runtime_workspace import runtime_workspace


def operation(target, action, **fields):
    return {"target": target, "operations": [{"action": action, **fields}]}


EXAMPLES = [
    operation("memory", "add", content="Prefer a small blue notebook."),
    operation("user", "add", content="The user prefers café tables."),
    operation("memory", "replace", old_text="blue", content="green"),
    operation("memory", "patch", old_text="blue", content="green"),
    operation("memory", "add", content="Temporary note for a single check."),
    operation("memory", "remove", old_text="Temporary note"),
]
FINAL = {"MEMORY.md": "Prefer a small green notebook.", "USER.md": "The user prefers café tables."}
FINAL_REVISION = 5
STOCK_DRIVER = """
import json, sys
from tools.memory_tool import MemoryStore, get_memory_dir, memory_tool
for action in json.load(sys.stdin):
    store = MemoryStore()
    store.load_from_disk()
    reply = json.loads(memory_tool(store=store, **action))
    files = {name: path.read_text(encoding='utf-8')
             for name in ('MEMORY.md', 'USER.md')
             if (path := get_memory_dir() / name).exists()}
    print(json.dumps({'reply': reply, 'files': files}))
"""


class Model:
    api_key = "demo-fixture-key"

    def __init__(self, call=None, expected_memory=None):
        self.call = call
        self.result = None
        self.expected_memory = expected_memory

    def chat(self, messages, *, tools, trace):
        if messages[-1]["role"] == "tool":
            assert not tools
            self.result = json.loads(messages[-1]["content"])
            return {"content": "The Hermes tool completed."}
        specs = {item["function"]["name"]: item["function"] for item in tools}
        assert set(specs) == {"memory", "conversation_stats"}
        assert specs["memory"]["parameters"]["properties"]["target"]["enum"] == ["memory", "user"]
        if self.expected_memory is not None:
            rendered = "\n".join(row["content"] for row in messages if row["role"] == "system")
            for name, value in FINAL.items():
                assert (value in rendered) == (name in self.expected_memory)
            if self.expected_memory:
                assert "MEMORY (your personal notes)" in rendered and "USER PROFILE (who the user is)" in rendered
        if self.call is None:
            return {"content": "The Hermes context was checked."}
        return {"content": None, "toolCalls": [{"id": "fixture-call", "type": "function", "function": {
            "name": "memory", "arguments": json.dumps(self.call),
        }}]}


class InterruptedModel(Model):
    def chat(self, messages, *, tools, trace):
        if messages[-1]["role"] == "tool":
            return {"content": None, "toolCalls": [{
                "id": "extra-call", "type": "function", "function": {"name": "memory", "arguments": "{}"},
            }]}
        return super().chat(messages, tools=tools, trace=trace)


def check(command, executable, store, member):
    with TemporaryDirectory(prefix="hermes-stock-memory-") as home:
        result = subprocess.run(
            [executable, "-I", "-c", STOCK_DRIVER], input=json.dumps(EXAMPLES),
            env={"HOME": home, "HERMES_HOME": str(Path(home, ".hermes")), "PATH": os.defpath},
            cwd=home, capture_output=True, text=True, check=True, timeout=30,
        )
    stock = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(stock) == len(EXAMPLES)
    assert [row["reply"]["success"] for row in stock] == [True, True, False, True, True, True]
    assert stock[-1]["files"] == FINAL

    def run_scoped(tenant, model, before_compare=None):
        def read():
            if before_compare is not None:
                before_compare()
            return store.request("GET", store.path(tenant))

        write = lambda candidate: store.put(tenant, candidate["revision"], candidate["files"])
        events = []
        with runtime_workspace(store.request("GET", store.path(tenant))) as workspace:
            _, _, receipt = run_workspace_turn(
                "Exercise pinned Hermes memory", [], executable, provider=model, workspace=workspace,
                trace=lambda *event: events.append(event), read_workspace=read, replace_workspace=write,
            )
        assert not any(value in str(events) for value in FINAL.values())
        return read(), receipt, events

    if command == "check":
        assert store.request("GET", store.path(member)) == {"revision": 0, "files": {}}
        revision = 0
        for call, baseline in zip(EXAMPLES, stock):
            model = Model(call)
            saved, receipt, events = run_scoped(member, model)
            assert model.result == baseline["reply"]
            if baseline["reply"]["success"]:
                revision += 1
                assert receipt == {"revision": revision, "files": [("USER" if call["target"] == "user" else "MEMORY") + ".md"]}
            else:
                assert receipt is None
            assert saved == {"revision": revision, "files": baseline["files"]}
            assert any(event[:2] == ("Tool", "tool.result") and event[2]["nativeName"] == "memory" for event in events)
        try:
            run_scoped(member, InterruptedModel(operation("memory", "add", content="Interrupted write.")))
        except ModelError as error:
            assert str(error) == "The demo permits one tool call per turn."
        else:
            raise AssertionError("Interrupted Hermes write returned a successful turn")
        assert store.request("GET", store.path(member)) == {"revision": FINAL_REVISION, "files": FINAL}

        competing = {"SOUL.md": "This revision won the comparison."}
        try:
            run_scoped(member + 2, Model(operation("memory", "add", content="Stale write.")),
                       before_compare=lambda: store.put(member + 2, 0, competing))
        except RuntimeError as error:
            assert str(error) == "The Actionbase workspace changed during the Hermes turn."
        else:
            raise AssertionError("Stale Hermes write replaced an authoritative revision")
        store.graph(member + 2, 1, competing)

        stats = run_turn("Use conversation_stats with last_n=1", [], executable)
        assert "Conversation stats: 0 turns" in str(stats)
    store.graph(member, FINAL_REVISION, FINAL)
    assert run_scoped(member, Model(expected_memory=FINAL))[:2] == ({"revision": FINAL_REVISION, "files": FINAL}, None)
    assert run_scoped(member + 1, Model(expected_memory={}))[:2] == ({"revision": 0, "files": {}}, None)
    print("Hermes stock tool parity, scoped bytes, and fresh-process recall verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "verify"))
    parser.add_argument("executable", help="Absolute path to the installed Hermes v1.0.0 Python interpreter.")
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--member", required=True, type=int)
    args = parser.parse_args()
    check(args.command, args.executable, WorkspaceStorageContract(args.base_url, "agent_store", None), args.member)
