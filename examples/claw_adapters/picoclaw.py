"""Run the PicoClaw v0.3.1 CLI against the local demo model."""

import json
import os
from pathlib import Path
from shutil import which
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from .demo_tool import demo_tool_server
from .picoclaw_memory import NATIVE_NAMES, TOOLS, ResidentMemory
from .stub_model import JSON_PROMPT_MARKER, openai_stub


SESSION_KEY = "agent:main:direct:demo"


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None, workspace=None) -> tuple[str, dict]:
    return _run_native_turn(message, turns, executable, provider=provider, trace=trace, workspace=workspace)


def run_workspace_turn(message, turns, executable, *, provider, trace, workspace, read_workspace, replace_workspace):
    memory = ResidentMemory(workspace.files, trace)
    event_id, payload = _run_native_turn(
        message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
    )
    memory.require_completed()
    if not memory.changed:
        return event_id, payload, None
    snapshot = read_workspace()
    if snapshot["revision"] != workspace.revision:
        raise RuntimeError("Actionbase workspace changed while PicoClaw was running.")
    updated = replace_workspace({"revision": workspace.revision, "files": memory.documents})
    revision = updated.get("revision")
    if revision != workspace.revision + 1 or updated.get("files") != memory.documents:
        raise RuntimeError("Actionbase returned an invalid PicoClaw workspace acknowledgment.")
    receipt = {"revision": revision, "files": sorted(memory.changed)}
    if trace is not None:
        trace("Runtime", "Commit Actionbase workspace", receipt)
    return event_id, payload, receipt


def _run_native_turn(message, turns, executable, *, provider, trace, workspace, memory=None):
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
    prompt = JSON_PROMPT_MARKER + "\n" + json.dumps({"history": history, "message": message}, ensure_ascii=False)

    memory_tools = {} if memory is None else {
        "workspace_tools": TOOLS, "workspace_dispatch": memory.dispatch,
    }
    bridge_tools = {} if memory is None else {"tool_bridge": memory}
    enabled_tools = ["mcp_demo_conversation_stats", *(NATIVE_NAMES.values() if memory is not None else ())]

    with (
        TemporaryDirectory(prefix="picoclaw-demo-", dir=workspace.root if workspace else None) as directory,
        openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=True,
                    **bridge_tools) as base_url,
        demo_tool_server(turns, trace, native_name="mcp_demo_conversation_stats", **memory_tools) as tool_url,
    ):
        root = Path(directory)
        home = root / "home"
        config_dir = home / ".picoclaw"
        sandbox = root / "workspace"
        scratch = root / "tmp"
        for path in (config_dir, sandbox, scratch):
            path.mkdir(parents=True)
        config = config_dir / "config.json"
        config.write_text(
            json.dumps({
                "version": 0,
                "agents": {"defaults": {
                    "workspace": str(sandbox),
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
                "tools": {
                    "mcp": {"enabled": True, "servers": {"demo": {
                        "enabled": True, "deferred": False, "type": "http", "url": tool_url,
                    }}},
                    "web": {"enabled": False},
                },
            }),
            encoding="utf-8",
        )
        (sandbox / "AGENT.md").write_text(
            f"---\ntools: [{', '.join(enabled_tools)}]\nmcpServers: [demo]\n---\n",
            encoding="utf-8",
        )

        try:
            result = subprocess.run(
                [binary, "--no-color", "agent", "--session", SESSION_KEY, f"--message={prompt}"],
                cwd=sandbox,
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
        marker = "\n🦞 ".encode()
        _, separator, response = result.stdout.rpartition(marker)
        if not separator or not response.strip():
            raise RuntimeError("PicoClaw did not return a reply.")
        reply = {"role": "assistant", "content": response.decode().strip()}
        if trace is not None:
            trace("PicoClaw", "Complete native turn", {
                "source": "native console response",
                "outcome": "success",
                "restoredMessages": len(history),
            })

    return f"picoclaw:{uuid4()}", {"messages": [user, reply]}
