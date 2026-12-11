"""Run the official NanoClaw v2026.11.0 agent runner in an isolated container."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import html
import json
import os
import subprocess
from shutil import which
from uuid import uuid4

from .demo_tool import DESCRIPTION, NAME, PARAMETERS, conversation_stats
from .provider import trace_event


NATIVE_TOOL_NAME = f"mcp__demo__{NAME}"
TOOL = {"type": "function", "function": {
    "name": NAME, "description": DESCRIPTION, "parameters": PARAMETERS,
}}
DEFAULT_IMAGE = "actionbase-agent-store/nanoclaw-demo:2026.11.0"
DOCKER_ENV = {
    "PATH", "HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "DOCKER_TLS_VERIFY",
    "DOCKER_CERT_PATH", "SSH_AUTH_SOCK", "SYSTEMROOT", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR",
}


def _trace_tool(trace, arguments, result):
    if trace is not None:
        trace("Tool", "tool.call", {"name": NAME, "nativeName": NATIVE_TOOL_NAME, "arguments": arguments})
        trace("Tool", "tool.result", {
            "name": NAME, "nativeName": NATIVE_TOOL_NAME, "status": "success", "result": result,
        })


def _model_bridge(process, payload, conversation, provider, trace):
    def send(message):
        process.stdin.write(json.dumps(message) + "\n")
        process.stdin.flush()

    send(payload)
    function_call = None
    arguments = None
    expected_result = None
    tool_observed = False
    for line in process.stdout:
        frame = json.loads(line)
        if not isinstance(frame, dict):
            raise RuntimeError("NanoClaw returned an invalid bridge frame.")
        if frame.get("providerRequest") is not True:
            return frame
        model_messages = conversation
        result = frame.get("result")
        tools = [TOOL] if frame.get("toolAvailable") is True and function_call is None else []
        if function_call is not None:
            if result != expected_result:
                raise RuntimeError("NanoClaw did not return the expected tool result.")
            if not tool_observed:
                _trace_tool(trace, arguments, result)
                tool_observed = True
            model_messages = [*conversation, {
                "role": "assistant", "content": None, "tool_calls": [function_call],
            }, {"role": "tool", "tool_call_id": function_call["id"], "content": json.dumps(result)}]
        completion = provider.chat(model_messages, tools=tools, trace=trace)
        calls = completion["toolCalls"]
        if calls:
            if not tools or len(calls) != 1:
                raise RuntimeError("NanoClaw rejected an unavailable tool call.")
            call = calls[0]
            try:
                function = call["function"]
                if (call["type"] != "function" or function["name"] != NAME
                        or not isinstance(call["id"], str) or not call["id"]):
                    raise ValueError
                arguments = json.loads(function["arguments"])
                last_n = arguments.get("last_n", 20)
                if (not isinstance(arguments, dict) or arguments.keys() - {"last_n"}
                        or type(last_n) is not int or not 1 <= last_n <= 20):
                    raise ValueError
            except (AttributeError, KeyError, TypeError, ValueError):
                raise RuntimeError("NanoClaw rejected an invalid tool call.") from None
            function_call = call
            expected_result = payload["windows"][last_n - 1]
            send({"call": {"id": "toolu_agent_store_demo", **arguments}})
        elif completion["finishReason"] == "tool_calls":
            raise RuntimeError("NanoClaw received an incomplete tool call.")
        else:
            send({"reply": completion["content"]})
    raise RuntimeError("NanoClaw ended before returning a model turn.")


def _run_live(command, payload, conversation, provider, trace, environment):
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, text=True, env=environment,
    ) as process, ThreadPoolExecutor(max_workers=1) as bridge:
        try:
            output = bridge.submit(
                _model_bridge, process, payload, conversation, provider, trace,
            ).result(timeout=40)
            if process.wait(timeout=5) != 0:
                raise RuntimeError("NanoClaw did not complete the live model turn.")
            return output
        except (TimeoutError, subprocess.TimeoutExpired) as error:
            raise RuntimeError("NanoClaw did not complete the live model turn.") from error
        finally:
            if process.poll() is None:
                process.kill()


def run_turn(
    message: str, turns: list[dict], executable: str, *, workspace,
    provider=None, trace=None,
) -> tuple[str, dict]:
    docker = which(executable)
    if docker is None:
        raise RuntimeError("The NanoClaw demo requires a Docker executable")

    image = os.environ.get("ACTIONBASE_AGENT_STORE_NANOCLAW_IMAGE", DEFAULT_IMAGE)
    name = f"agent-store-nanoclaw-{uuid4().hex}"
    history = [item for turn in turns for item in turn["payload"]["messages"]]
    conversation = workspace.model_messages([*history, {"role": "user", "content": message}])
    trace = workspace.trace_callback(trace)
    command = [
        docker, "run", "--rm", "--pull=never", "--network=none", "--read-only",
        "--cap-drop=ALL", "--security-opt=no-new-privileges",
        "--tmpfs=/workspace:rw,uid=1000,gid=1000,mode=0700,size=64m",
        "--tmpfs=/tmp:rw,mode=1777,size=64m", "--name", name, "-i", image,
    ]
    payload = {
        "message": message, "history": history, "live": provider is not None,
        "windows": [conversation_stats(turns, {"last_n": n}) for n in range(1, 21)],
    }
    environment = {key: os.environ[key] for key in DOCKER_ENV if key in os.environ}
    if trace is not None:
        trace("NanoClaw", "Start isolated runner", {
            "historyMessages": len(history),
            "transport": "SQLite mailbox",
            "workspaceStorage": "Actionbase",
            "workspaceRevision": workspace.revision,
        })
    try:
        if provider is not None:
            output = _run_live(command, payload, conversation, provider, trace, environment)
        else:
            result = subprocess.run(
                command, input=json.dumps(payload) + "\n", capture_output=True,
                text=True, timeout=40, check=True, env=environment,
            )
            output = json.loads(result.stdout)
            for reply in output.get("modelCalls", []):
                trace_event(trace, "stub", "Handle local Anthropic Messages request",
                            method="POST", path="/v1/messages", status=200, payload=reply)
    except subprocess.CalledProcessError:
        raise RuntimeError("NanoClaw failed; check that its demo image is built") from None
    except (subprocess.TimeoutExpired, OSError, RuntimeError, ValueError):
        with suppress(OSError, subprocess.SubprocessError):
            subprocess.run([docker, "rm", "--force", name], capture_output=True, timeout=5, env=environment)
        raise

    tool = output.get("tool")
    if tool and provider is None:
        arguments = {key: value for key, value in tool["call"].items() if key == "last_n"}
        _trace_tool(trace, arguments, tool["result"])
    event_id = f"nanoclaw:{output['inReplyTo']}"
    if trace is not None:
        trace("NanoClaw", "Read completed mailbox reply", {"eventId": event_id})
    return event_id, {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": html.unescape(output["text"])},
    ]}
