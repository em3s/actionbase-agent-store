"""Run one official OpenClaw CLI turn against the demo's loopback model."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID

from .demo_tool import demo_tool_server
from .openclaw_memory import NATIVE_NAMES, TOOLS, ResidentMemory
from .stub_model import openai_stub


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None, workspace=None, memory=None) -> tuple[str, dict]:
    """Record the lifecycle of the real runtime invocation."""
    started = monotonic()
    if trace is not None:
        trace("Runtime", "Adapter started", {"runtime": "OpenClaw"})
    try:
        event_id, payload, observed = _run_turn(
            message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
        )
    except Exception:
        if trace is not None:
            trace("Runtime", "Adapter failed", {
                "runtime": "OpenClaw", "durationMs": round((monotonic() - started) * 1000),
            })
        raise
    if trace is not None:
        trace("Runtime", "Adapter completed", {
            "runtime": "OpenClaw", "durationMs": round((monotonic() - started) * 1000),
            **observed,
        })
    return event_id, payload


def run_workspace_turn(message, turns, executable, *, provider=None, trace=None, workspace,
                       read_workspace, replace_workspace):
    if provider is None:
        event_id, payload = run_turn(message, turns, executable, trace=trace, workspace=workspace)
        return event_id, payload, None
    initial = {"revision": workspace.revision, "files": dict(workspace.files)}
    memory = ResidentMemory(workspace.files, executable, trace)
    event_id, payload = run_turn(
        message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
    )
    if not memory.changed:
        return event_id, payload, None
    if any(provider.api_key in memory.documents[path] for path in memory.changed):
        raise RuntimeError("OpenClaw could not save the resident document.")
    if read_workspace() != initial:
        raise RuntimeError("The Actionbase workspace changed during the OpenClaw turn.")
    updated = replace_workspace({"revision": workspace.revision, "files": memory.documents})
    revision = workspace.revision + 1
    if updated != {"revision": revision, "files": memory.documents}:
        raise RuntimeError("Actionbase did not confirm the OpenClaw workspace update.")
    receipt = {"revision": revision, "files": sorted(memory.changed)}
    if trace is not None:
        trace("Runtime", "Commit Actionbase workspace", receipt)
    return event_id, payload, receipt


def _run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None, workspace=None, memory=None) -> tuple[str, dict, dict]:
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

    with TemporaryDirectory(prefix="agent-store-openclaw-", dir=workspace.root if workspace else None) as directory:
        root = Path(directory)
        scratch = root / "workspace"
        scratch.mkdir()
        home = root / "home"
        home.mkdir()
        temp = root / "tmp"
        temp.mkdir()
        env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "HOME": str(home),
            "TMPDIR": str(temp),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
            "OPENCLAW_HOME": str(home),
            "OPENCLAW_STATE_DIR": str(root / "state"),
        }
        managed_names = ()
        workspace_tools = {}
        if memory is not None:
            memory.environment = env
            managed_names = NATIVE_NAMES
            workspace_tools = {"workspace_tools": TOOLS, "workspace_dispatch": memory.dispatch}
        with (
            openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=True,
                        tool_bridge=memory) as base_url,
            demo_tool_server(turns, trace, native_name="demo__conversation_stats", **workspace_tools) as tool_url,
        ):
            config = root / "openclaw.json"
            config.write_text(json.dumps({
                "agents": {"defaults": {
                    "model": {"primary": "local/demo-model"},
                    "contextInjection": "never",
                }},
                "plugins": {"enabled": False},
                "tools": {"allow": ["demo__conversation_stats", *(NATIVE_NAMES[name] for name in managed_names)],
                          "toolSearch": False},
                "mcp": {"servers": {"demo": {"transport": "streamable-http", "url": tool_url, "enabled": True,
                                               "toolFilter": {"include": ["conversation_stats", *managed_names]}}}},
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
                        "compat": {"supportsTools": True},
                    }],
                }}},
            }), encoding="utf-8")
            try:
                result = subprocess.run(
                    [command, "agent", "exec", "--config", str(config),
                     "--cwd", str(scratch), "--message-file", "-", "--json",
                     "--code-mode", "direct", "--thinking", "off", "--timeout", "20"],
                    cwd=scratch,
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

    observed = {}
    assistant_turns = response.get("assistantTurns")
    if type(assistant_turns) is int and assistant_turns >= 0:
        observed["assistantTurns"] = assistant_turns
    tools = response.get("toolSummary")
    calls = tools.get("calls") if isinstance(tools, dict) else None
    if type(calls) is int and calls >= 0:
        observed["toolCalls"] = calls
    return f"openclaw:{session_id}", {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": assistant},
    ]}, observed
