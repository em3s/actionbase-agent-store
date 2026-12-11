#!/usr/bin/env python3
"""Check pinned ZeroClaw memory tools against a disposable Actionbase server."""

import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
from threading import Thread
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from claw_adapters.provider import LiveProvider
from claw_adapters.zeroclaw import run_memory_turn
from claw_adapters.zeroclaw_memory import TOOL_SPECS


FIXTURE_KEY = "zeroclaw-contract-loopback-key"
MEMORY_KEY = "favorite_color"
PROMPT = "내가 보라색을 좋아한다고 기억해줘."
NOTE = "테스트 사용자는 보라색을 선호한다."
FOREIGN_NOTE = "다른 테스트 사용자는 초록색을 선호한다."


@contextmanager
def model_fixture(tool, arguments, expected, prompt, requests):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != f"Bearer {FIXTURE_KEY}":
                self.send_error(400)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(body)
            if len(requests) == 1:
                offered = {item["function"]["name"]: item["function"] for item in body["tools"]}
                for spec in TOOL_SPECS:
                    assert offered[spec["name"]] == spec
                assert body["messages"][-1] == {"role": "user", "content": prompt}
                message = {"role": "assistant", "content": None, "tool_calls": [{
                    "id": "call_contract_memory", "type": "function",
                    "function": {"name": tool, "arguments": json.dumps(arguments)},
                }]}
                reason = "tool_calls"
            else:
                call, result = body["messages"][-2:]
                assert call["tool_calls"][0]["function"]["name"] == tool
                assert result["tool_call_id"] == call["tool_calls"][0]["id"]
                assert expected in result["content"], result
                message = {"role": "assistant", "content": "Fixture received the memory result."}
                reason = "stop"
            response = json.dumps({"model": "fixture-model", "choices": [{
                "message": message, "finish_reason": reason,
            }]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield LiveProvider(FIXTURE_KEY, "fixture-model", f"http://127.0.0.1:{server.server_port}/v1")
        finally:
            server.shutdown()
            thread.join()


def run(server, binary):
    member = uuid4().int % (2**62) + 1

    def turn(target, tool, arguments, expected, *, prompt="Check the memory operation."):
        calls, trace = [], []
        with model_fixture(tool, arguments, expected, prompt, calls) as provider:
            _, payload = run_memory_turn(
                prompt, [], binary, provider=provider, trace=lambda *event: trace.append(event),
                memory_url=f"{server}/agent-store/v1/memories/{target}",
            )
        assert len(calls) == 2, calls
        assert payload["messages"][-1]["content"] == "Fixture received the memory result."
        actions = [(action, detail["name"]) for actor, action, detail in trace if actor == "Tool"]
        assert actions == [("tool.call", tool), ("tool.result", tool)], actions

    turn(member, "memory_store", {"key": MEMORY_KEY, "content": NOTE}, "Stored memory: " + MEMORY_KEY, prompt=PROMPT)
    turn(member + 1, "memory_store", {"key": MEMORY_KEY, "content": FOREIGN_NOTE, "category": "preferences"},
         "Stored memory: " + MEMORY_KEY)
    turn(member, "memory_recall", {"query": MEMORY_KEY}, f"[core] {MEMORY_KEY}: {NOTE}")
    turn(member + 1, "memory_recall", {"query": "*"}, f"[preferences] {MEMORY_KEY}: {FOREIGN_NOTE}")
    turn(member, "memory_forget", {"key": MEMORY_KEY}, "Forgot memory: " + MEMORY_KEY)
    turn(member, "memory_recall", {}, "No memories found.")
    turn(member, "memory_forget", {"key": MEMORY_KEY}, "No memory found with key: " + MEMORY_KEY)
    turn(member + 1, "memory_recall", {}, f"[preferences] {MEMORY_KEY}: {FOREIGN_NOTE}")
    calls, trace = [], []
    with model_fixture("memory_store", {"key": MEMORY_KEY, "content": NOTE},
                       "Error: Actionbase did not confirm the memory operation.", PROMPT, calls) as provider:
        try:
            run_memory_turn(PROMPT, [], binary, provider=provider, trace=lambda *event: trace.append(event),
                            memory_url=f"{server}/unavailable-memory-route")
        except RuntimeError as error:
            assert str(error) == "ZeroClaw could not complete its Actionbase memory operation.", error
        else:
            raise AssertionError("ZeroClaw confirmed an unverified memory write.")
    assert len(calls) == 2, calls
    assert any(actor == "Tool" and action == "tool.result" and detail["status"] == "error"
               for actor, action, detail in trace)
    print("ZeroClaw v0.9.0 memory store, recall, forgetting, isolation, and failed-write checks passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True, help="Disposable Actionbase Agent Store URL")
    parser.add_argument("--zeroclaw", required=True, help="Path to the ZeroClaw v0.9.0 executable")
    args = parser.parse_args()
    version = subprocess.run([args.zeroclaw, "--version"], check=True, capture_output=True, text=True).stdout.split()
    if version[:2] != ["zeroclaw", "0.9.0"]:
        parser.error("use the pinned ZeroClaw 0.9.0 runtime")
    run(args.base_url.rstrip("/"), args.zeroclaw)


if __name__ == "__main__":
    main()
