"""Run a turn in a local Hermes Agent v1.0.0 installation."""

from contextlib import redirect_stdout
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic


def run_turn(message, turns, executable, *, provider=None, trace=None):
    """Record the lifecycle of the real runtime invocation."""
    started = monotonic()
    if trace is not None:
        trace("Runtime", "Adapter started", {"runtime": "Hermes"})
    try:
        event_id, payload = _run_turn(
            message, turns, executable, provider=provider, trace=trace,
        )
    except Exception:
        if trace is not None:
            trace("Runtime", "Adapter failed", {
                "runtime": "Hermes", "durationMs": round((monotonic() - started) * 1000),
            })
        raise
    if trace is not None:
        trace("Runtime", "Adapter completed", {
            "runtime": "Hermes", "durationMs": round((monotonic() - started) * 1000),
        })
    return event_id, payload


def _run_turn(message, turns, executable, *, provider=None, trace=None):
    from .stub_model import openai_stub

    python = shutil.which(executable)
    if not python:
        raise RuntimeError("Set the Hermes executable to its installed Python interpreter.")
    history = [item for turn in turns for item in turn["payload"]["messages"]]
    with (
        TemporaryDirectory(prefix="hermes-demo-") as home,
        openai_stub(message, turns, provider=provider, trace=trace) as base_url,
    ):
        hermes_home = Path(home, ".hermes")
        hermes_home.mkdir()
        Path(hermes_home, "config.yaml").write_text(json.dumps({
            "_config_version": 50,
            "model": {
                "provider": "custom",
                "default": "demo-model",
                "base_url": base_url,
                "context_length": 128000,
            },
        }))
        env = {
            "HOME": home,
            "HERMES_HOME": str(hermes_home),
            "PATH": os.defpath,
            "XDG_CONFIG_HOME": str(Path(home, ".config")),
            "XDG_DATA_HOME": str(Path(home, ".local", "share")),
            "XDG_CACHE_HOME": str(Path(home, ".cache")),
        }
        try:
            result = subprocess.run(
                [os.path.abspath(python), "-I", str(Path(__file__).resolve())],
                input=json.dumps({"base_url": base_url, "message": message, "history": history}),
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                cwd=home,
                env=env,
                timeout=45,
                check=True,
            )
            turn = json.loads(result.stdout)
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            raise RuntimeError("Hermes did not complete the local demo turn.") from error
    return f"hermes:{turn['turn_id']}", {
        "messages": [
            {"role": "user", "content": message},
            {"role": "assistant", "content": turn["reply"]},
        ],
    }


def main():
    request = json.load(sys.stdin)
    with redirect_stdout(sys.stderr):
        from run_agent import AIAgent

        agent = AIAgent(
            base_url=request["base_url"],
            api_key="local-placeholder",
            provider="custom",
            api_mode="chat_completions",
            model="demo-model",
            enabled_toolsets=[],
            quiet_mode=True,
            skip_context_files=True,
            skip_memory=True,
            skip_background_review=True,
            max_iterations=1,
        )
        try:
            result = agent.run_conversation(request["message"], conversation_history=request["history"])
        finally:
            agent.close()
    if not result["completed"] or not result["final_response"] or not result["turn_id"]:
        raise RuntimeError("Incomplete Hermes turn.")
    print(json.dumps({"turn_id": result["turn_id"], "reply": result["final_response"]}))


if __name__ == "__main__":
    main()
