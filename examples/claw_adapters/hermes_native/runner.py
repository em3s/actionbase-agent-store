"""Run one pinned Hermes turn with host-owned completed native history."""

from contextlib import redirect_stdout
import json
import math
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

FORMAT = "hermes-1.0.0-snapshot-v1"
TOOL = "conversation_stats"
MAX_INPUT = 256 * 1024
MAX_STATE = 128 * 1024
MAX_MESSAGES = 256
SESSION_ID = re.compile(r"[0-9]{8}_[0-9]{6}_[a-f0-9]{6}")
CALL_ID = re.compile(r"[A-Za-z0-9_:-]{1,128}")


def wire(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def require(value):
    if not value:
        raise ValueError("Unsupported Hermes native checkpoint or turn")


def scoped_arguments(value):
    return isinstance(value, dict) and (
        not value or (value.keys() == {"last_n"} and type(value["last_n"]) is int and 1 <= value["last_n"] <= 20)
    )


def decode_arguments(value):
    require(isinstance(value, str) and len(value) <= 128)

    def unique(pairs):
        keys = dict(pairs)
        require(len(keys) == len(pairs))
        return keys

    arguments = json.loads(value, object_pairs_hook=unique)
    require(scoped_arguments(arguments))
    return arguments


def project(session_id, raw):
    require(isinstance(session_id, str) and SESSION_ID.fullmatch(session_id))
    require(isinstance(raw, list) and 2 <= len(raw) <= MAX_MESSAGES)
    messages, calls = [], {}
    complete = True
    for row in raw:
        role, content, timestamp = row["role"], row["content"], row["timestamp"]
        require(type(timestamp) in (int, float) and 0 <= timestamp < 2**53 and math.isfinite(timestamp))
        message = {"role": role, "content": content, "timestamp": timestamp}
        if role == "user":
            require(complete and not calls and isinstance(content, str))
            complete = False
        elif role == "assistant":
            require(not complete and not calls)
            reason = row["finish_reason"]
            message["finish_reason"] = reason
            if reason == "tool_calls":
                require(isinstance(content, str))
                tool_calls = row["tool_calls"]
                require(isinstance(tool_calls, list) and tool_calls)
                message["tool_calls"] = []
                for call in tool_calls:
                    identity, function = call["id"], call["function"]
                    require(isinstance(identity, str) and CALL_ID.fullmatch(identity) and identity not in calls)
                    require(call["type"] == "function" and function["name"] == TOOL)
                    decode_arguments(function["arguments"])
                    calls[identity] = TOOL
                    message["tool_calls"].append({
                        "id": identity, "type": "function",
                        "function": {"name": TOOL, "arguments": function["arguments"]},
                    })
            else:
                require(reason == "stop" and isinstance(content, str) and content.strip() and not row.get("tool_calls"))
                complete = True
        elif role == "tool":
            identity = row["tool_call_id"]
            require(isinstance(content, str) and isinstance(identity, str) and
                    row["name"] == row["tool_name"] == calls.pop(identity, None) == TOOL)
            message |= {"tool_call_id": identity, "name": TOOL, "tool_name": TOOL}
        else:
            raise ValueError("Unsupported Hermes native role")
        messages.append(message)
    state = {"format": FORMAT, "sessionId": session_id, "messages": messages}
    require(messages[0]["role"] == "user" and complete and not calls and len(wire(state)) <= MAX_STATE)
    return state


def loopback(value, *, model=False):
    uri = urlsplit(value)
    require(uri.scheme == "http" and uri.hostname == "127.0.0.1" and uri.port and
            not (uri.username or uri.password or uri.query or uri.fragment) and
            (not model or uri.path == "/v1"))
    return value


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


def main():
    packet = sys.stdin.buffer.read(MAX_INPUT + 1)
    require(0 < len(packet) <= MAX_INPUT)
    request = json.loads(packet)
    require(isinstance(request, dict) and request.keys() == {"message", "prior", "base_url", "tool_url"})
    message, prior = request["message"], request["prior"]
    require(isinstance(message, str) and message.strip())
    if prior is not None:
        require(isinstance(prior, dict) and prior == project(prior["sessionId"], prior["messages"]))
    base_url, tool_url = loopback(request["base_url"], model=True), loopback(request["tool_url"])
    home = Path(os.environ["HERMES_HOME"])
    require(not home.exists())
    home.mkdir(mode=0o700)
    (home / "config.yaml").write_bytes(wire({
        "_config_version": 50, "tools": {"tool_search": {"enabled": "off"}},
        "model": {"provider": "custom", "default": "demo-model", "base_url": base_url, "context_length": 128000},
    }))

    with redirect_stdout(sys.stderr):
        from run_agent import AIAgent
        from tools.registry import registry

        used = False

        def stats(arguments, **kwargs):
            nonlocal used
            require(not used and scoped_arguments(arguments))
            used = True
            identity = kwargs.get("tool_call_id") or "hermes"
            payload = {"jsonrpc": "2.0", "id": identity, "method": "tools/call",
                       "params": {"name": TOOL, "arguments": arguments}}
            tool_request = Request(tool_url, data=wire(payload), headers={"Content-Type": "application/json"})
            with build_opener(NoRedirect()).open(tool_request, timeout=5) as response:
                result = json.loads(response.read(MAX_STATE + 1))
            require(result["id"] == identity and not result["result"].get("isError"))
            blocks = result["result"]["content"]
            require(len(blocks) == 1 and blocks[0]["type"] == "text" and isinstance(blocks[0]["text"], str))
            return blocks[0]["text"]

        registry.register(TOOL, "agent-store-native", {
            "name": TOOL, "description": "Read counts of persisted user and assistant messages in prior turns.",
            "parameters": {"type": "object", "additionalProperties": False,
                           "properties": {"last_n": {"type": "integer", "minimum": 1, "maximum": 20}}},
        }, stats)
        agent = AIAgent(
            base_url=base_url, api_key="loopback-only", provider="custom", api_mode="chat_completions",
            model="demo-model", enabled_toolsets=["agent-store-native"], quiet_mode=True,
            skip_context_files=True, skip_memory=True, skip_background_review=True, max_iterations=3,
            session_id=prior["sessionId"] if prior else None,
        )
        agent._persist_disabled = True
        try:
            result = agent.run_conversation(message, conversation_history=prior["messages"] if prior else [])
            session_id = agent.session_id
        finally:
            agent.close()
    reply, turn_id = result["final_response"], result["turn_id"]
    require(result["completed"] and not result["failed"] and not result["interrupted"] and
            isinstance(reply, str) and reply.strip() and isinstance(turn_id, str) and CALL_ID.fullmatch(turn_id))
    state = project(session_id, result["messages"])
    sys.stdout.buffer.write(wire({"reply": reply, "turnId": turn_id, "state": state}) + b"\n")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print("Hermes could not complete the native checkpoint turn.", file=sys.stderr)
        sys.exit(1)
