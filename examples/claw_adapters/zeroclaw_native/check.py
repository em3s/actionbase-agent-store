#!/usr/bin/env python3
"""Cold single-shot ZeroClaw checkpoint proof, with localhost synthetic services."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

MESSAGES = (
    "/new\nRead conversation_stats for the last 3 turns.\n줄바꿈과 끝 공백  ",
    "/exit\n/think high\nWas the prior actual tool result restored?\n  마지막 줄",
)
FAIL_MESSAGE = "/exit\nThis turn should fail before export."
REPLIES = ("Tool completed.", "Restored the exact previous native tool result.")
TOOL_NAME = "demo__conversation_stats"
CALL_ID = "fixture_stats_1"
RESULT = {"turns": 0, "userMessages": 0, "assistantMessages": 0}
MAX_STATE = 128 * 1024


@contextmanager
def server(dispatch):
    errors = []
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            try:
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                status, response = dispatch(self.path, payload)
            except (AssertionError, ValueError, KeyError, TypeError) as error:
                errors.append(str(error) or "Unexpected request.")
                status, response = 400, {"error": {"message": "Unexpected fixture request."}}
            content = json.dumps(response).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        thread = Thread(target=http.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{http.server_port}"
        finally:
            http.shutdown()
            thread.join()
        assert not errors, errors


def model_reply(content, *, calls=None):
    frame = {"role": "assistant", "content": content}
    if calls:
        frame["tool_calls"] = calls
    return 200, {"id": "chatcmpl-fixture", "object": "chat.completion", "created": 0, "model": "demo-model",
                "choices": [{"index": 0, "message": frame, "finish_reason": "tool_calls" if calls else "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}


def run(binary):
    requests, dispatches, tool_frames = [], [], []

    def model(path, request):
        assert path == "/v1/chat/completions" and request.get("model") == "demo-model", path
        rows = request["messages"]
        assert rows[0]["role"] == "system"
        current = [row for row in rows[1:] if row["role"] == "user"][-1]["content"]
        step = len(requests)
        requests.append(rows)
        if step == 0:
            assert current == MESSAGES[0], {"step": step, "received": current}
            assert [item["function"]["name"] for item in request["tools"]] == [TOOL_NAME], request.get("tools")
            return model_reply(None, calls=[{"id": CALL_ID, "type": "function", "function": {
                "name": TOOL_NAME, "arguments": '{"last_n":3}',
            }}])
        if step >= 3:
            assert current == FAIL_MESSAGE
            return 400, {"error": {"message": "Fixture rejects the turn.", "type": "invalid_request_error"}}
        calls = [call for row in rows if row["role"] == "assistant" for call in row.get("tool_calls", [])]
        results = [row for row in rows if row["role"] == "tool"]
        assert len(calls) == len(results) == 1 and calls[0]["id"] == results[0]["tool_call_id"]
        assert (calls[0]["function"]["name"], json.loads(calls[0]["function"]["arguments"])) == (TOOL_NAME, {"last_n": 3})
        assert json.loads(results[0]["content"]) == RESULT
        if step == 1:
            assert current == MESSAGES[0], {"step": step, "received": current}
            tool_frames.extend((calls[0], results[0]))
            return model_reply(REPLIES[0])
        assert step == 2, step
        assert current == MESSAGES[1], {"step": step, "received": current}
        assert calls[0] == tool_frames[0] and results[0] == tool_frames[1]
        assert [row["role"] for row in rows] == ["system", "user", "assistant", "tool", "assistant", "user"]
        return model_reply(REPLIES[1])

    def tool(path, request):
        assert path == "/tool"
        if "id" not in request:
            return 202, {}
        method = request["method"]
        if method == "initialize":
            result = {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}},
                      "serverInfo": {"name": "single-shot-fixture", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [{"name": "conversation_stats", "description": "Read prior conversation counts.",
                                 "inputSchema": {"type": "object", "properties": {"last_n": {"type": "integer"}},
                                                 "additionalProperties": False}}]}
        else:
            assert method == "tools/call", method
            assert request["params"] == {"name": "conversation_stats", "arguments": {"last_n": 3}}
            dispatches.append(method)
            result = {"content": [{"type": "text", "text": json.dumps(RESULT)}]}
        return 200, {"jsonrpc": "2.0", "id": request["id"], "result": result}

    prior = None
    with server(model) as model_url, server(tool) as tool_url:
        for ordinal, message in enumerate((*MESSAGES, FAIL_MESSAGE)):
            with TemporaryDirectory(prefix="zero-shot-scope-") as directory:
                root = Path(directory)
                config, work, temporary = root / "config", root / "workspace", root / "tmp"
                for path in (config, work, temporary):
                    path.mkdir()
                state = root / "session.json"
                if prior is not None:
                    state.write_text(json.dumps(prior, ensure_ascii=False), encoding="utf-8")
                (config / "config.toml").write_text(f'''schema_version = 4

[channels]
session_persistence = false
session_backend = "jsonl"

[providers.models.custom.demo]
uri = "{model_url}/v1"
model = "demo-model"
api_key = "fixture-only"
native_tools = true

[runtime_profiles.demo]
agentic = true
max_tool_iterations = 3

[risk_profiles.demo]
allowed_tools = ["{TOOL_NAME}"]
auto_approve = ["{TOOL_NAME}"]

[[mcp.servers]]
name = "demo"
transport = "http"
url = "{tool_url}/tool"

[mcp_bundles.demo]
servers = ["demo"]

[agents.demo]
model_provider = "custom.demo"
runtime_profile = "demo"
risk_profile = "demo"
mcp_bundles = ["demo"]

[agents.demo.memory]
backend = "none"
''', encoding="utf-8")
                completed = subprocess.run([binary, "--config-dir", str(config), "agent", "--agent", "demo",
                                            "--session-state-file", str(state), "--message=" + message],
                                           stdin=subprocess.DEVNULL, capture_output=True, timeout=30, cwd=work,
                                           env={"HOME": str(root), "TMPDIR": str(temporary), "PATH": "/usr/bin:/bin",
                                                "XDG_CONFIG_HOME": str(root / "xdg-config"),
                                                "XDG_DATA_HOME": str(root / "xdg-data"),
                                                "XDG_CACHE_HOME": str(root / "xdg-cache")})
                data = state.read_bytes()
                if message == FAIL_MESSAGE:
                    assert completed.returncode != 0
                    assert data == json.dumps(prior, ensure_ascii=False).encode()
                    continue
                assert completed.returncode == 0, (completed.stdout[-1500:], completed.stderr[-2500:])
                assert len(data) <= MAX_STATE
                current = json.loads(data)
                assert current.keys() == {"version", "history", "history_has_trim_breadcrumb"}
                assert current["version"] == 2 and current["history_has_trim_breadcrumb"] is False
                system, *history = current["history"]
                assert system["role"] == "system" and all(row["role"] != "system" for row in history)
                current["history"] = history
                if ordinal == 0:
                    assert [row["role"] for row in history] == ["user", "assistant", "tool", "assistant"]
                    call = json.loads(history[1]["content"])
                    result = json.loads(history[2]["content"])
                    assert call == {"content": None, "tool_calls": [
                        {"id": CALL_ID, "name": TOOL_NAME, "arguments": '{"last_n":3}'},
                    ]}
                    assert result["attachments"] == [] and result["tool_call_id"] == CALL_ID
                    assert json.loads(result["content"]) == RESULT
                assert [row["content"] for row in history if row["role"] == "user"] == list(MESSAGES[:ordinal + 1])
                assert current["history"][-1] == {"role": "assistant", "content": REPLIES[ordinal]}
                if prior is not None:
                    assert len(current["history"]) == len(prior["history"]) + 2
                    assert current["history"][:len(prior["history"])] == prior["history"]
                for path in root.rglob("*"):
                    if path.is_file():
                        with path.open("rb") as contents:
                            assert contents.read(16) != b"SQLite format 3\0", path.relative_to(root)
                prior = current
            assert not root.exists()
    assert len(requests) >= 4 and len(dispatches) == 1
    print("Two exact multiline/slash single-shot turns, native v2 history, ")
    print("previous Rust tool frames byte-identical, one MCP effect, no SQLite, fresh scratch removed, failed turn preserved previous snapshot.")


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve()))
