"""Run the official NanoClaw v2026.11.0 agent runner in an isolated container."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
import html
import json
import os
import subprocess
from shutil import which
from uuid import uuid4

from .provider import trace_event


DEFAULT_IMAGE = "actionbase-agent-store/nanoclaw-demo:2026.11.0"
DOCKER_ENV = {
    "PATH", "HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "DOCKER_TLS_VERIFY",
    "DOCKER_CERT_PATH", "SSH_AUTH_SOCK", "SYSTEMROOT", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR",
}


def _model_bridge(process, payload, provider, trace):
    conversation = [*payload["history"], {"role": "user", "content": payload["message"]}]

    def send(message):
        process.stdin.write(json.dumps(message) + "\n")
        process.stdin.flush()

    send(payload)
    for line in process.stdout:
        frame = json.loads(line)
        if not isinstance(frame, dict):
            raise RuntimeError("NanoClaw returned an invalid bridge frame.")
        if frame.get("providerRequest") is not True:
            return frame
        reply = provider.complete(conversation, trace=trace)
        send({"reply": reply})
    raise RuntimeError("NanoClaw ended before returning a model turn.")


def _run_live(command, payload, provider, trace, environment):
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, text=True, env=environment,
    ) as process, ThreadPoolExecutor(max_workers=1) as bridge:
        try:
            output = bridge.submit(_model_bridge, process, payload, provider, trace).result(timeout=40)
            if process.wait(timeout=5) != 0:
                raise RuntimeError("NanoClaw did not complete the live model turn.")
            return output
        except (TimeoutError, subprocess.TimeoutExpired) as error:
            raise RuntimeError("NanoClaw did not complete the live model turn.") from error
        finally:
            if process.poll() is None:
                process.kill()


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None) -> tuple[str, dict]:
    docker = which(executable)
    if docker is None:
        raise RuntimeError("The NanoClaw demo requires a Docker executable")

    image = os.environ.get("ACTIONBASE_AGENT_STORE_NANOCLAW_IMAGE", DEFAULT_IMAGE)
    name = f"agent-store-nanoclaw-{uuid4().hex}"
    history = [item for turn in turns for item in turn["payload"]["messages"]]
    command = [docker, "run", "--rm", "--pull=never", "--network=none", "--name", name, "-i", image]
    payload = {"message": message, "history": history, "live": provider is not None}
    environment = {key: os.environ[key] for key in DOCKER_ENV if key in os.environ}
    if trace is not None:
        trace("NanoClaw", "Start isolated runner", {
            "historyMessages": len(history),
            "transport": "SQLite mailbox",
        })
    try:
        if provider is not None:
            output = _run_live(command, payload, provider, trace, environment)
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

    event_id = f"nanoclaw:{output['inReplyTo']}"
    if trace is not None:
        trace("NanoClaw", "Read completed mailbox reply", {"eventId": event_id})
    return event_id, {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": html.unescape(output["text"])},
    ]}
