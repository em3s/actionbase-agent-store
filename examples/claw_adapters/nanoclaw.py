"""Run the official NanoClaw v2026.11.0 agent runner in an isolated container."""

import html
import json
import os
import subprocess
from shutil import which
from uuid import uuid4


DEFAULT_IMAGE = "actionbase-agent-store/nanoclaw-demo:2026.11.0"


def run_turn(message: str, turns: list[dict], executable: str) -> tuple[str, dict]:
    docker = which(executable)
    if docker is None:
        raise RuntimeError("The NanoClaw demo requires a Docker executable")

    image = os.environ.get("ACTIONBASE_AGENT_STORE_NANOCLAW_IMAGE", DEFAULT_IMAGE)
    name = f"agent-store-nanoclaw-{uuid4().hex}"
    history = [item for turn in turns for item in turn["payload"]["messages"]]
    try:
        result = subprocess.run(
            [docker, "run", "--rm", "--pull=never", "--network=none", "--name", name, "-i", image],
            input=json.dumps({"message": message, "history": history}),
            capture_output=True,
            text=True,
            timeout=40,
            check=True,
        )
    except subprocess.TimeoutExpired:
        subprocess.run([docker, "rm", "--force", name], capture_output=True, timeout=5)
        raise RuntimeError("NanoClaw did not complete the demo turn") from None
    except subprocess.CalledProcessError:
        raise RuntimeError("NanoClaw failed; check that its demo image is built") from None

    output = json.loads(result.stdout)
    return f"nanoclaw:{output['inReplyTo']}", {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": html.unescape(output["text"])},
    ]}
