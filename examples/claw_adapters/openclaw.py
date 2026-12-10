"""Run one official OpenClaw CLI turn against the demo's loopback model."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from uuid import UUID

from .stub_model import openai_stub


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None) -> tuple[str, dict]:
    """Return the runtime turn ID and message pair to persist in Agent Store."""
    command = shutil.which(executable)
    if command is None:
        raise RuntimeError("OpenClaw executable not found")
    command = str(Path(command).resolve())

    history = [
        f"{item['role']}: {item['content']}"
        for turn in turns
        for item in turn["payload"]["messages"]
    ]
    prompt = f"Current user message:\n{message}"
    if history:
        transcript = "\n".join(history)
        prompt = f"Prior conversation:\n{transcript}\n\n{prompt}"

    with TemporaryDirectory(prefix="agent-store-openclaw-") as directory:
        root = Path(directory)
        workspace = root / "workspace"
        workspace.mkdir()
        home = root / "home"
        home.mkdir()
        env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "OPENCLAW_HOME": str(home),
            "OPENCLAW_STATE_DIR": str(root / "state"),
        }
        with openai_stub(message, turns, provider=provider, trace=trace) as base_url:
            config = root / "openclaw.json"
            config.write_text(json.dumps({
                "agents": {"defaults": {
                    "model": {"primary": "local/demo-model"},
                    "contextInjection": "never",
                }},
                "plugins": {"enabled": False},
                "tools": {"deny": ["*"], "toolSearch": False},
                "models": {"providers": {"local": {
                    "baseUrl": base_url,
                    "api": "openai-completions",
                    "apiKey": "local-demo",
                    "models": [{
                        "id": "demo-model",
                        "name": "Agent Store demo model",
                        "reasoning": False,
                        "input": ["text"],
                        "contextWindow": 65536,
                        "maxTokens": 1024,
                        "compat": {"supportsTools": False},
                    }],
                }}},
            }), encoding="utf-8")
            try:
                result = subprocess.run(
                    [command, "agent", "exec", "--config", str(config),
                     "--cwd", str(workspace), "--message-file", "-", "--json",
                     "--code-mode", "direct", "--thinking", "off", "--timeout", "20"],
                    cwd=workspace,
                    env=env,
                    input=prompt,
                    encoding="utf-8",
                    capture_output=True,
                    timeout=45,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as failure:
                raise RuntimeError("Could not run the OpenClaw demo turn") from failure

    if result.returncode != 0:
        raise RuntimeError("The OpenClaw demo turn failed")
    try:
        response = json.loads(result.stdout)
        session_id = UUID(response["sessionId"])
        assistant = response["final"]
        if (response["ok"] is not True or response["provider"] != "local"
                or response["model"] != "demo-model" or not isinstance(assistant, str)
                or not assistant.strip()):
            raise ValueError("Unexpected result")
    except (KeyError, TypeError, ValueError) as failure:
        raise RuntimeError("OpenClaw did not return a valid local turn") from failure

    return f"openclaw:{session_id}", {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": assistant},
    ]}
