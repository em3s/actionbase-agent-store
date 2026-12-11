"""Verify a completed Hermes tool context across two fresh processes."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread


MARKER = "hermes-tool-only-reef-mauve"
TOOL = "conversation_stats"
CALL_ID = "fixture-hermes-call-1"
FIRST_REPLY = "The fixture tool completed."
SECOND_REPLY = "The native tool result was restored."


class Fixture(BaseHTTPRequestHandler):
    model_requests = 0
    tool_calls = 0

    def log_message(self, *_args):
        pass

    def reply(self, content_type, body):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path not in {"/tool", "/v1/chat/completions"}:
            self.send_error(404)
            return
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/tool":
            assert request["params"] == {"name": TOOL, "arguments": {}}
            Fixture.tool_calls += 1
            return self.reply("application/json", json.dumps({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {"content": [{"type": "text", "text": MARKER}]},
            }).encode())

        rows = request["messages"]
        step = Fixture.model_requests
        Fixture.model_requests += 1
        message = {"role": "assistant"}
        if step == 0:
            assert {item["function"]["name"] for item in request["tools"]} == {TOOL}
            message |= {"content": None, "tool_calls": [{
                "id": CALL_ID, "type": "function", "function": {"name": TOOL, "arguments": "{}"},
            }]}
        elif step == 1:
            assert rows[-1]["role"] == "tool" and MARKER in rows[-1]["content"]
            message["content"] = FIRST_REPLY
        elif step == 2:
            assert rows[-1]["role"] == "user" and MARKER not in rows[-1]["content"]
            tool_rows = [row for row in rows if row["role"] == "tool"]
            tool_calls = [call for row in rows for call in row.get("tool_calls", [])]
            assert len(tool_rows) == len(tool_calls) == 1
            assert tool_rows[0]["tool_call_id"] == tool_calls[0]["id"]
            assert MARKER in tool_rows[0]["content"]
            message["content"] = SECOND_REPLY
        else:
            raise AssertionError("Unexpected completion request")

        common = {"id": "fixture", "created": 1, "model": "demo-model"}
        finish = "tool_calls" if step == 0 else "stop"
        if request.get("stream"):
            if step == 0:
                message["tool_calls"][0]["index"] = 0
            chunks = [
                {"delta": {"role": "assistant"}, "finish_reason": None},
                {"delta": message, "finish_reason": None},
                {"delta": {}, "finish_reason": finish},
            ]
            data = "".join("data: " + json.dumps({
                **common, "object": "chat.completion.chunk", "choices": [{"index": 0, **chunk}],
            }) + "\n\n" for chunk in chunks)
            return self.reply("text/event-stream", (data + "data: [DONE]\n\n").encode())
        return self.reply("application/json", json.dumps({
            **common, "object": "chat.completion",
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
        }).encode())


def check(launcher):
    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        endpoint = f"http://127.0.0.1:{server.server_port}"
        prior = None
        try:
            for message, reply in (("Use the fixture tool.", FIRST_REPLY),
                                   ("What did the earlier tool return?", SECOND_REPLY)):
                with TemporaryDirectory(prefix="hermes-native-proof-") as directory:
                    root = Path(directory)
                    env = {
                        "HOME": directory, "PATH": os.defpath, "TMPDIR": directory,
                        "HERMES_HOME": str(root / ".hermes"), "XDG_CONFIG_HOME": str(root / ".config"),
                        "XDG_DATA_HOME": str(root / ".local/share"), "XDG_CACHE_HOME": str(root / ".cache"),
                    }
                    result = subprocess.run(
                        [launcher], cwd=root, env=env, capture_output=True, text=True, timeout=25,
                        input=json.dumps({"message": message, "prior": prior, "base_url": endpoint + "/v1",
                                          "tool_url": endpoint + "/tool"}),
                    )
                    assert result.returncode == 0, result.stderr
                    turn = json.loads(result.stdout)
                    assert turn["reply"] == reply
                    state = turn["state"]
                    assert state["format"] == "hermes-1.0.0-snapshot-v1"
                    if prior:
                        assert state["sessionId"] == prior["sessionId"]
                        assert state["messages"][:len(prior["messages"])] == prior["messages"]
                    prior = state
                    assert all(path.suffix not in {".db", ".sqlite", ".sqlite3", ".jsonl"}
                               for path in root.rglob("*") if path.is_file())
            assert Fixture.model_requests == 3 and Fixture.tool_calls == 1
            print(json.dumps({"nativeColdRecall": True, "modelRequests": 3, "toolExecutions": 1,
                              "nativeDatabaseFiles": 0}))
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("launcher", type=Path)
    check(parser.parse_args().launcher.resolve())
