#!/usr/bin/env python3
"""Compare pinned PicoClaw's resident tools with their Actionbase-backed equivalents."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

from workspace_storage import WorkspaceStorageContract

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
from claw_adapters.picoclaw import run_workspace_turn
from claw_adapters.picoclaw_memory import NATIVE_NAMES, PATHS
from runtime_workspace import runtime_workspace


MEMORY = "Stable synthetic fact: green comets.\n"
USER = "Stable synthetic preference: blue kites.\n"
NOTE = "Another synthetic fact: cold mornings.\n"
OPERATIONS = [
    ("write_file", {"path": "memory/MEMORY.md", "content": MEMORY}),
    ("write_file", {"path": "USER.md", "content": USER}),
    ("append_file", {"path": "memory/MEMORY.md", "content": NOTE}),
    ("edit_file", {"path": "memory/MEMORY.md", "old_text": "green", "new_text": "blue"}),
    ("write_file", {"path": "USER.md", "content": "This replacement should be denied."}),
    ("read_file", {"path": "memory/MEMORY.md", "offset": 7, "length": 12}),
    ("read_file", {"path": "USER.md"}),
]
FINAL = {"MEMORY.md": MEMORY.replace("green", "blue") + NOTE, "USER.md": USER}


def call(name, arguments):
    return {"id": "fixture-call", "type": "function", "function": {
        "name": name, "arguments": json.dumps(arguments),
    }}


def baseline(executable):
    class Model(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            result = [row for row in request["messages"] if row["role"] == "tool"]
            content = {"content": "Completed."}
            if result:
                outputs.append(result[-1]["content"])
            else:
                name, arguments = OPERATIONS[len(outputs)]
                content = {"content": None, "tool_calls": [call(name, arguments)]}
            body = json.dumps({"choices": [{"message": content,
                "finish_reason": "stop" if result else "tool_calls"}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    outputs = []
    with TemporaryDirectory(prefix="picoclaw-stock-memory-") as directory, ThreadingHTTPServer(("127.0.0.1", 0), Model) as server:
        root = Path(directory)
        home = root / "home"
        stock = root / "workspace"
        home.mkdir()
        stock.mkdir()
        (stock / "AGENT.md").write_text(
            f"---\ntools: [{', '.join(NATIVE_NAMES)}]\n---\n", encoding="utf-8",
        )
        config = home / "config.json"
        config.write_text(json.dumps({
            "version": 0,
            "agents": {"defaults": {
                "workspace": str(stock), "model_name": "demo-model", "restrict_to_workspace": True,
                "context_window": 131072, "max_tokens": 1024,
            }},
            "model_list": [{
                "model_name": "demo-model", "provider": "openai", "model": "demo-model",
                "api_base": f"http://127.0.0.1:{server.server_port}/v1", "api_key": "fixture",
            }],
        }), encoding="utf-8")
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            snapshots = []
            for index in range(len(OPERATIONS)):
                result = subprocess.run(
                    [executable, "--no-color", "agent", "--session", f"agent:main:direct:fixture{index}",
                     "--message=Exercise the stock resident memory tool"],
                    cwd=stock, env={"HOME": str(home), "PATH": os.defpath, "PICOCLAW_CONFIG": str(config)},
                    capture_output=True, check=True, text=True, timeout=20,
                )
                assert "🦞 Completed." in result.stdout
                assert len(outputs) == index + 1
                snapshots.append({name: path.read_text(encoding="utf-8") for relative, name in PATHS.items()
                                  if (path := stock / relative).is_file()})
        finally:
            server.shutdown()
            thread.join()
    assert snapshots[-1] == FINAL
    return zip(outputs, snapshots)


class Model:
    def __init__(self, operation, *, saved=None, interrupt=False):
        self.operation = operation
        self.saved = saved
        self.interrupt = interrupt
        self.result = None

    def chat(self, messages, *, tools, trace):
        if messages[-1]["role"] == "tool":
            self.result = json.loads(messages[-1]["content"])
            assert not tools
            assert messages[-2]["tool_calls"][0]["function"]["name"] == self.operation[0]
            if self.interrupt:
                return {"content": None, "toolCalls": [call(*self.operation)]}
            return {"content": "Completed."}
        assert {tool["function"]["name"] for tool in tools} == {"mcp_demo_conversation_stats", *NATIVE_NAMES}
        if self.saved is not None:
            rendered = "\n".join(row["content"] for row in messages if row["role"] == "system")
            for path, marker in FINAL.items():
                assert (marker in rendered) == (path in self.saved)
            return {"content": "Fresh workspace checked."}
        return {"content": None, "toolCalls": [call(*self.operation)]}


def check(mode, executable, store, member):
    def read(tenant):
        return store.request("GET", store.path(tenant))

    def run(tenant, model, *, before_compare=None):
        def read_again():
            if before_compare is not None:
                before_compare()
            return read(tenant)

        events = []
        with runtime_workspace(read(tenant)) as workspace:
            _, _, receipt = run_workspace_turn(
                "Exercise a scoped PicoClaw resident memory tool", [], executable, provider=model,
                trace=lambda *event: events.append(event), workspace=workspace, read_workspace=read_again,
                replace_workspace=lambda snapshot: store.put(tenant, snapshot["revision"], snapshot["files"]),
            )
            assert not any(workspace.root.iterdir())
        assert all(marker not in str(events) for marker in (MEMORY, USER, NOTE))
        return receipt, events

    if mode == "check":
        store.graph(member, 0, {})
        revision = 0
        for operation, (stock_result, stock_files) in zip(OPERATIONS, baseline(executable), strict=True):
            model = Model(operation)
            receipt, events = run(member, model)
            assert model.result["text"] == stock_result, (model.result, stock_result)
            assert bool(receipt) == (revision < 4)
            if receipt:
                revision += 1
                assert receipt == {"revision": revision, "files": [PATHS[operation[1]["path"]]]}
            store.graph(member, revision, stock_files)
            assert any(item[0:2] == ("Tool", "tool.result") and item[2]["nativeName"] == NATIVE_NAMES[operation[0]]
                       for item in events)

        for arguments, interrupt in [
            ({"path": "../USER.md", "content": "Blocked path."}, False),
            ({"path": "USER.md", "content": "Cancelled operation."}, True),
        ]:
            try:
                run(member, Model(("append_file", arguments), interrupt=interrupt))
            except RuntimeError:
                pass
            else:
                raise AssertionError("A blocked PicoClaw turn unexpectedly completed.")
        try:
            run(member + 2, Model(("write_file", {"path": "USER.md", "content": "Stale write."})),
                before_compare=lambda: store.put(member + 2, 0, {"USER.md": "Competing revision."}))
        except RuntimeError as error:
            assert "workspace changed" in str(error)
        else:
            raise AssertionError("A stale PicoClaw write unexpectedly completed.")
        store.graph(member + 2, 1, {"USER.md": "Competing revision."})
    store.graph(member, 4, FINAL)
    assert run(member, Model(None, saved=FINAL))[0] is None
    assert run(member + 1, Model(None, saved={}))[0] is None
    print("PicoClaw resident memory matches stock tool results and Actionbase graph bytes.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "verify"))
    parser.add_argument("executable")
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--member", required=True, type=int)
    args = parser.parse_args()
    check(args.command, args.executable, WorkspaceStorageContract(args.base_url, "agent_store", None), args.member)
