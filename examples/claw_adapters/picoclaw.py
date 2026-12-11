"""Run the PicoClaw v0.3.1 CLI against the local demo model."""

import json
import os
from pathlib import Path
from shutil import which
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from .stub_model import openai_stub


SESSION_KEY = "agent:main:direct:demo"
SESSION_FILE = "agent_main_direct_demo"


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None) -> tuple[str, dict]:
    binary = which(executable)
    if binary is None:
        raise RuntimeError("PicoClaw v0.3.1 executable was not found.")
    binary = str(Path(binary).resolve())

    history = [
        {"role": item["role"], "content": item["content"]}
        for turn in turns
        for item in turn["payload"]["messages"]
    ]
    user = {"role": "user", "content": message}

    with (
        TemporaryDirectory(prefix="picoclaw-demo-") as directory,
        openai_stub(message, turns, provider=provider, trace=trace) as base_url,
    ):
        root = Path(directory)
        home = root / "home"
        config_dir = home / ".picoclaw"
        workspace = root / "workspace"
        sessions = workspace / "sessions"
        scratch = root / "tmp"
        for path in (config_dir, sessions, scratch):
            path.mkdir(parents=True)
        config = config_dir / "config.json"
        config.write_text(
            json.dumps({
                "version": 0,
                "agents": {"defaults": {
                    "workspace": str(workspace),
                    "model_name": "demo-model",
                    "restrict_to_workspace": True,
                    "context_window": 131072,
                    "max_tokens": 1024,
                }},
                "model_list": [{
                    "model_name": "demo-model",
                    "provider": "openai",
                    "model": "demo-model",
                    "api_base": base_url,
                    "api_key": "local-demo",
                }],
                "tools": {"mcp": {"enabled": False}, "web": {"enabled": False}},
            }),
            encoding="utf-8",
        )
        (workspace / "AGENT.md").write_text(
            "---\ntools: []\nmcpServers: []\n---\n", encoding="utf-8",
        )
        if history:
            # PicoClaw migrates this documented session format and then appends to JSONL.
            (sessions / f"{SESSION_FILE}.json").write_text(
                json.dumps({"key": SESSION_KEY, "messages": history}, ensure_ascii=False),
                encoding="utf-8",
            )

        try:
            result = subprocess.run(
                [binary, "--no-color", "agent", "--session", SESSION_KEY, f"--message={message}"],
                cwd=workspace,
                env={
                    "HOME": str(home),
                    "PATH": os.defpath,
                    "PICOCLAW_CONFIG": str(config),
                    "TERM": "dumb",
                    "TMPDIR": str(scratch),
                },
                capture_output=True,
                timeout=20,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("PicoClaw did not finish the turn in time.") from error
        if result.returncode:
            raise RuntimeError(f"PicoClaw exited with status {result.returncode}.")
        transcript = sessions / f"{SESSION_FILE}.jsonl"
        if not transcript.is_file():
            raise RuntimeError("PicoClaw did not persist its session transcript.")
        with transcript.open(encoding="utf-8") as file:
            messages = [
                {"role": item["role"], "content": item["content"]}
                for item in map(json.loads, file)
            ]
        if (messages[:-1] != history + [user]
                or messages[-1]["role"] != "assistant"
                or not isinstance(messages[-1]["content"], str)
                or not messages[-1]["content"]):
            raise RuntimeError("PicoClaw did not persist one new user and assistant turn.")
        reply = messages[-1]
        if f"\n🦞 {reply['content']}\n".encode() not in result.stdout:
            raise RuntimeError("PicoClaw console output differs from the persisted reply.")
        if trace is not None:
            trace("PicoClaw", "Persist native session", {
                "source": "native session transcript",
                "outcome": "success",
                "restoredMessages": len(history),
                "appendedMessages": 2,
            })

    return f"picoclaw:{uuid4()}", {"messages": [user, reply]}
