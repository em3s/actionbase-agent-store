"""Verify the real NanoClaw adapter's stateless sandbox with a local model."""

import argparse
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import subprocess
from threading import Thread
from unittest.mock import patch
from uuid import uuid4

from examples.claw_adapters.nanoclaw import run_turn
from examples.claw_adapters.provider import LiveProvider
from examples.runtime_workspace import runtime_workspace


def verify(docker):
    fixture_id = uuid4()
    container = f"agent-store-nanoclaw-{fixture_id.hex}"
    marker = f"workspace-fixture-{fixture_id.hex}"
    snapshot = {"revision": 15, "files": {"AGENTS.md": marker}}
    user = {"role": "user", "content": "Green comet"}
    assistant = {"role": "assistant", "content": "You said: Green comet"}
    message = {"role": "user", "content": "What did I say?"}
    turns = [{"payload": {"messages": [user, assistant]}}]
    checked = []
    fixture_tool = {
        "id": "fixture-tool", "type": "function",
        "function": {"name": "conversation_stats", "arguments": '{"last_n":1}'},
    }

    class TestModel(BaseHTTPRequestHandler):
        mode = None
        tool_rounds = 0

        def log_message(self, *_):
            pass

        def do_POST(self):
            try:
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert self.path == "/v1/chat/completions"
                expected = workspace.model_messages([user, assistant, message])
                if self.mode in {"valid", "repeat"} and self.tool_rounds:
                    assert request["messages"] == [*expected, {
                        "role": "assistant", "content": None, "tool_calls": [fixture_tool],
                    }, {"role": "tool", "tool_call_id": fixture_tool["id"],
                        "content": json.dumps({"turns": 1, "userMessages": 1, "assistantMessages": 1})}]
                    assert "tools" not in request
                else:
                    assert request["messages"] == expected
                    assert [tool["function"]["name"] for tool in request["tools"]] == ["conversation_stats"]
                config = json.loads(subprocess.check_output([
                    docker, "inspect", "--format", "{{json .HostConfig}}", container,
                ], timeout=5))
                assert config["ReadonlyRootfs"]
                assert config["NetworkMode"] == "none"
                assert not config.get("Binds") and not config.get("Mounts")
                assert set(config["Tmpfs"]) == {"/tmp", "/workspace"}
                assert "size=64m" in config["Tmpfs"]["/workspace"]
                assert "size=64m" in config["Tmpfs"]["/tmp"]
                # The live runtime is present. A missing marker on disk shows
                # the system input went directly to the provider.
                result = subprocess.run([
                    docker, "exec", container, "grep", "-r", "-l", "-F", marker,
                    "/workspace", "/tmp",
                ], capture_output=True, timeout=5)
                assert result.returncode == 1 and not result.stdout and not result.stderr
            except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
                checked.append(error)
                self.send_error(500)
                return

            checked.append(True)
            completion = {"content": "The provider received Actionbase state."}
            if self.mode in {"unknown", "invalid"}:
                function = {
                    "name": "unexpected_tool" if self.mode == "unknown" else "conversation_stats",
                    "arguments": '{"last_n":21}',
                }
                completion["tool_calls"] = [{**fixture_tool, "function": function}]
            if self.mode in {"valid", "repeat"}:
                if self.tool_rounds == 0 or self.mode == "repeat":
                    completion = {"content": None, "tool_calls": [fixture_tool]}
                TestModel.tool_rounds += 1
            data = json.dumps({"choices": [{"message": completion}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with runtime_workspace({"revision": 0, "files": {}}) as empty:
        _, reply = run_turn(user["content"], [], docker, workspace=empty)
        assert reply["messages"] == [user, assistant]
        tool_events = []
        _, tool_reply = run_turn("Run conversation_stats", turns, docker, workspace=empty,
                                 trace=lambda *event: tool_events.append(event))
        assert tool_reply["messages"][-1]["content"] == (
            'Conversation stats: {"turns":1,"userMessages":1,"assistantMessages":1}'
        )
        assert [(action, item["nativeName"]) for component, action, item in tool_events
                if component == "Tool"] == [
            ("tool.call", "mcp__demo__conversation_stats"), ("tool.result", "mcp__demo__conversation_stats"),
        ]

    events = []
    with runtime_workspace(snapshot) as workspace, HTTPServer(("127.0.0.1", 0), TestModel) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        provider = LiveProvider("fixture-only-key", "fixture-model", f"http://127.0.0.1:{server.server_port}/v1")
        try:
            with patch("examples.claw_adapters.nanoclaw.uuid4", return_value=fixture_id):
                _, reply = run_turn(message["content"], turns, docker, workspace=workspace,
                                    provider=provider, trace=lambda *event: events.append(event))
            assert subprocess.run([docker, "inspect", container], capture_output=True, timeout=5).returncode != 0
            for mode in ("unknown", "invalid"):
                TestModel.mode = mode
                rejected_events = []
                with patch("examples.claw_adapters.nanoclaw.uuid4", return_value=fixture_id):
                    try:
                        run_turn(message["content"], turns, docker, workspace=workspace,
                                 provider=provider, trace=lambda *event: rejected_events.append(event))
                    except RuntimeError as error:
                        assert str(error) == "NanoClaw rejected an invalid tool call."
                    else:
                        raise AssertionError("NanoClaw accepted an unsupported tool call.")
                assert all(component != "Tool" for component, _, _ in rejected_events)
                assert not any(action == "Read completed mailbox reply" for _, action, _ in rejected_events)
                assert subprocess.run([docker, "inspect", container], capture_output=True, timeout=5).returncode != 0
            TestModel.mode = "valid"
            live_tool_events = []
            with patch("examples.claw_adapters.nanoclaw.uuid4", return_value=fixture_id):
                _, live_tool_reply = run_turn(message["content"], turns, docker, workspace=workspace,
                                               provider=provider, trace=lambda *event: live_tool_events.append(event))
            assert live_tool_reply["messages"][-1]["content"] == "The provider received Actionbase state."
            assert [(component, action) for component, action, _ in live_tool_events][-5:] == [
                ("Tool", "tool.call"), ("Tool", "tool.result"), ("Model", "Request completion"),
                ("Model", "Completion received"), ("NanoClaw", "Read completed mailbox reply"),
            ]
            assert marker not in json.dumps(live_tool_events)
            TestModel.mode = "repeat"
            TestModel.tool_rounds = 0
            repeated_events = []
            with patch("examples.claw_adapters.nanoclaw.uuid4", return_value=fixture_id):
                try:
                    run_turn(message["content"], turns, docker, workspace=workspace,
                             provider=provider, trace=lambda *event: repeated_events.append(event))
                except RuntimeError as error:
                    assert str(error) == "The model API returned an unrequested tool call."
                else:
                    raise AssertionError("NanoClaw accepted a repeated tool call.")
            assert sum(action == "tool.call" for _, action, _ in repeated_events) == 1
            assert not any(action == "Read completed mailbox reply" for _, action, _ in repeated_events)
        except RuntimeError as error:
            if checked and isinstance(checked[-1], Exception):
                raise AssertionError("NanoClaw sandbox proof failed") from checked[-1]
            raise error
        finally:
            server.shutdown()
            thread.join()
        assert not list(workspace.root.iterdir())

    assert checked == [True] * 7 and TestModel.tool_rounds == 2, checked
    assert reply["messages"][-1]["content"] == "The provider received Actionbase state."
    assert [component for component, _, _ in events] == ["NanoClaw", "Model", "Model", "NanoClaw"]
    assert marker not in json.dumps(events)
    assert subprocess.run([docker, "inspect", container], capture_output=True, timeout=5).returncode != 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker", default="docker", help="Docker CLI or a dedicated context wrapper")
    verify(parser.parse_args().docker)
    print("NanoClaw sandbox, Actionbase-only model context, native tool dispatch, and cleanup passed.")
