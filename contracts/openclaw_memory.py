#!/usr/bin/env python3
"""Verify the pinned OpenClaw resident tools over actual Actionbase rows."""

import argparse
import json
from pathlib import Path
import sys

from workspace_storage import WorkspaceStorageContract

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from claw_adapters.openclaw import run_workspace_turn
from claw_adapters.provider import ModelError
from runtime_workspace import runtime_workspace


BASE = "Fixture notes.\n다음 줄: violet.\n"
FINAL = {"MEMORY.md": BASE.replace("violet", "café"), "USER.md": "Prefers concise illustrations. 🌱"}
NAMES = {"demo__conversation_stats", "memory_get", "write", "edit"}


class FixtureModel:
    api_key = "local-fixture-only"

    def __init__(self, name, arguments):
        self.name, self.arguments = name, arguments
        self.result = None

    def chat(self, messages, *, tools, trace):
        if messages[-1]["role"] == "tool":
            assert not tools
            self.result = json.loads(messages[-1]["content"])
            return {"content": "The scoped OpenClaw tool returned."}
        assert {tool["function"]["name"] for tool in tools} == NAMES
        return {"content": None, "toolCalls": [{"id": "resident-probe", "type": "function", "function": {
            "name": self.name, "arguments": json.dumps(self.arguments, ensure_ascii=False),
        }}]}


def check(command, executable, contract, member):
    def turn(tenant, name, arguments, expected_success=True):
        def read():
            return contract.request("GET", contract.path(tenant))

        def replace(snapshot):
            return contract.put(tenant, snapshot["revision"], snapshot["files"])

        trace = []
        model = FixtureModel(name, arguments)
        with runtime_workspace(read()) as workspace:
            _, _, receipt = run_workspace_turn("Use the resident workspace tool.", [], executable, provider=model,
                                               trace=lambda *event: trace.append(event), workspace=workspace,
                                               read_workspace=read, replace_workspace=replace)
            assert not any(workspace.root.iterdir())
        assert model.result["success"] == expected_success
        assert any(row[:2] == ("Tool", "tool.result") and row[2]["nativeName"] == f"demo__{name}" for row in trace)
        assert not any(value in str(trace) for value in FINAL.values())
        return model.result, receipt

    if command == "check":
        result, receipt = turn(member, "write", {"path": "MEMORY.md", "content": BASE})
        assert result["text"] == f"Successfully wrote {len(BASE.encode())} bytes to MEMORY.md"
        assert receipt == {"revision": 1, "files": ["MEMORY.md"]}
        result, receipt = turn(member, "edit", {"path": "MEMORY.md", "edits": [{"oldText": "violet", "newText": "café"}]})
        assert result["text"] == "Successfully replaced 1 block(s) in MEMORY.md."
        assert receipt == {"revision": 2, "files": ["MEMORY.md"]}
        result, receipt = turn(member, "write", {"path": "USER.md", "content": FINAL["USER.md"]})
        assert receipt == {"revision": 3, "files": ["USER.md"]}
        result, receipt = turn(member, "edit", {
            "path": "MEMORY.md", "edits": [{"oldText": "nonexistent", "newText": "invalid"}],
        }, expected_success=False)
        assert receipt is None
        try:
            turn(member, "write", {"path": "../USER.md", "content": "outside scope"})
        except ModelError as error:
            assert str(error) == "The model requested invalid managed tool arguments."
        else:
            raise AssertionError("OpenClaw allowed a path outside the resident documents")
    contract.graph(member, 3, FINAL)
    contract.graph(member + 1, 0, {})
    result, receipt = turn(member, "memory_get", {"path": "MEMORY.md", "from": 2, "lines": 1})
    assert (result, receipt) == ({"success": True, "status": "ok", "path": "MEMORY.md",
                                 "from": 2, "lines": 1, "text": "다음 줄: café."}, None)
    result, receipt = turn(member, "memory_get", {"path": "USER.md"})
    assert result["text"] == FINAL["USER.md"] and receipt is None
    result, receipt = turn(member + 1, "memory_get", {"path": "MEMORY.md"}, expected_success=False)
    assert (result["status"], result["text"], receipt) == ("not_found", "", None)
    print("OpenClaw resident write, exact edit/recall, and scoped Actionbase bytes verified.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "verify"))
    parser.add_argument("executable")
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--member", required=True, type=int)
    args = parser.parse_args()
    check(args.command, args.executable, WorkspaceStorageContract(args.base_url, "agent_store", None), args.member)
