"""Verify cold native MCP recall with no carried runtime filesystem."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from claw_adapters.demo_tool import demo_tool_server


MARKER = "openclaw-proof-saffron-delta"
TOOL = "demo__memory_get"
ARGUMENTS = {"path": "MEMORY.md"}
REQUESTS = []
CALLS = []
FIXTURE_TOOL = {
    "name": "memory_get",
    "description": "Read a test fixture.",
    "inputSchema": {
        "type": "object", "properties": {"path": {"type": "string", "enum": ["MEMORY.md"]}},
        "required": ["path"], "additionalProperties": False,
    },
}


class Model(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        rows = request["messages"]
        step = len(REQUESTS)
        REQUESTS.append(rows)
        if step == 0:
            assert {row["function"]["name"] for row in request["tools"]} == {TOOL}
            message = {"role": "assistant", "content": None, "tool_calls": [{
                "id": "mcp-fixture-first", "type": "function",
                "function": {"name": TOOL, "arguments": json.dumps(ARGUMENTS)},
            }]}
        elif step == 1:
            assert rows[-1]["role"] == "tool" and MARKER in rows[-1]["content"]
            message = {"role": "assistant", "content": "Fixture complete."}
        elif step == 2:
            results = [row for row in rows if row["role"] == "tool"]
            history = [call for row in rows for call in row.get("tool_calls", [])]
            assert len(results) == len(history) == 1 and MARKER in results[0]["content"]
            assert history[0]["id"] == results[0]["tool_call_id"]
            message = {"role": "assistant", "content": "Native tool state restored."}
        else:
            raise AssertionError(f"Unexpected model request {step}")
        body = json.dumps({
            "id": "chatcmpl-audit", "object": "chat.completion", "created": 1, "model": "demo-model",
            "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls" if step == 0 else "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def dispatch(name, arguments):
    assert name == "memory_get" and arguments == ARGUMENTS
    CALLS.append(name)
    return {"result": MARKER}


def check_scratch(state):
    metadata = {}
    allowed_databases = {"client/credentials.sqlite", "state/openclaw.sqlite"}
    allowed_rows = {"client_credential_migration", "config_machine_state", "config_health_entries", "schema_meta"}
    for path in sorted(state.rglob("*.sqlite")):
        location = path.relative_to(state).as_posix()
        assert location in allowed_databases
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as database:
            tables = [table for (table,) in database.execute("select name from sqlite_master where type='table'")]
            counts = {table: database.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0] for table in tables}
        nonempty = {table: count for table, count in counts.items() if count}
        assert nonempty.keys() <= allowed_rows
        metadata[location] = nonempty
    assert not list(state.rglob("*.jsonl"))
    return metadata


def check(launcher):
    with (
        TemporaryDirectory(prefix="openclaw-native-audit-") as directory,
        demo_tool_server([], workspace_tools=[FIXTURE_TOOL], workspace_dispatch=dispatch) as mcp,
        ThreadingHTTPServer(("127.0.0.1", 0), Model) as server,
    ):
        root = Path(directory)
        home, workspace, scratch, state = (root / name for name in ("home", "workspace", "tmp", "state"))
        config = root / "openclaw.json"
        config.write_text(json.dumps({
            "agents": {"defaults": {"workspace": str(workspace), "model": {"primary": "local/demo-model"},
                                    "contextInjection": "never"}},
            "plugins": {"enabled": False},
            "tools": {"allow": [TOOL], "toolSearch": False},
            "mcp": {"servers": {"demo": {"transport": "streamable-http", "url": mcp, "enabled": True,
                                        "toolFilter": {"include": ["memory_get"]}}}},
            "models": {"providers": {"local": {
                "baseUrl": f"http://127.0.0.1:{server.server_port}/v1", "api": "openai-completions",
                "apiKey": "fixture-only", "models": [{"id": "demo-model", "name": "Fixture", "reasoning": False,
                                                     "input": ["text"], "contextWindow": 65536, "maxTokens": 1024,
                                                     "compat": {"supportsTools": True}}],
            }}},
        }))
        env = {
            "PATH": os.defpath, "HOME": str(home), "TMPDIR": str(scratch),
            "XDG_CONFIG_HOME": str(home / ".config"), "XDG_DATA_HOME": str(home / ".local/share"),
            "XDG_CACHE_HOME": str(home / ".cache"), "OPENCLAW_HOME": str(home),
            "OPENCLAW_STATE_DIR": str(state), "OPENCLAW_CONFIG_PATH": str(config),
        }
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            prior = None
            for prompt, reply in (("Use the test tool.", "Fixture complete."),
                                  ("What did the previous tool return?", "Native tool state restored.")):
                for folder in (home, workspace, scratch, state):
                    if folder.exists():
                        shutil.rmtree(folder)
                    folder.mkdir()
                agent = state / "agents/main/agent"
                agent.mkdir(parents=True)
                agent.chmod(0o500)
                try:
                    result = subprocess.run([launcher], cwd=workspace, env=env, text=True, capture_output=True,
                                            input=json.dumps({"message": prompt, "prior": prior}), timeout=22)
                    assert not any(agent.iterdir()), "OpenClaw wrote into the disabled agent directory"
                finally:
                    agent.chmod(0o700)
                assert result.returncode == 0, result.stderr
                completed = json.loads(result.stdout)
                assert completed["reply"] == reply
                prior = completed["state"]
                assert any(row.get("message", {}).get("role") == "toolResult" for row in prior["entries"])
                metadata = check_scratch(state)
            assert len(CALLS) == 1 and len(REQUESTS) == 3
            print(json.dumps({"nativeColdRecall": True, "modelRequests": len(REQUESTS),
                              "toolExecutions": len(CALLS), "scratchDatabases": metadata}))
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("launcher", type=Path)
    check(parser.parse_args().launcher.resolve())
