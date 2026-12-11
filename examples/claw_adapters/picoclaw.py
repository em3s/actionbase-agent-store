"""Run the PicoClaw v0.3.1 CLI against the local demo model."""

import json
import os
from pathlib import Path
from shutil import which
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from . import picoclaw_snapshot
from .demo_tool import demo_tool_server
from .picoclaw_memory import NATIVE_NAMES, TOOLS, ResidentMemory
from .stub_model import JSON_PROMPT_MARKER, openai_stub


SESSION_KEY = "agent:main:direct:demo"


def run_turn(message: str, turns: list[dict], executable: str, *, provider=None, trace=None, workspace=None) -> tuple[str, dict]:
    event_id, payload, _ = _run_native_turn(message, turns, executable, provider=provider, trace=trace, workspace=workspace)
    return event_id, payload


def run_workspace_turn(message, turns, executable, *, provider, trace, workspace, read_workspace, replace_workspace):
    memory = ResidentMemory(workspace.files, trace)
    event_id, payload, _ = _run_native_turn(
        message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
    )
    return event_id, payload, _commit_workspace(memory, workspace, read_workspace, replace_workspace, trace)


def run_snapshot_turn(message, turns, executable, *, prior, provider, trace, workspace, read_workspace, replace_workspace):
    if prior is not None:
        picoclaw_snapshot.validate_snapshot(prior)
    memory = ResidentMemory(workspace.files, trace) if provider is not None else None
    event_id, payload, state = _run_native_turn(
        message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
        snapshot_mode=True, prior=prior,
    )
    return event_id, payload, _commit_workspace(memory, workspace, read_workspace, replace_workspace, trace), state


def _commit_workspace(memory, workspace, read_workspace, replace_workspace, trace):
    if memory is None:
        return None
    memory.require_completed()
    if not memory.changed:
        return None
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
    return receipt


def _run_native_turn(message, turns, executable, *, provider, trace, workspace, memory=None,
                     snapshot_mode=False, prior=None):
    binary = which(executable)
    if binary is None:
        raise RuntimeError("PicoClaw v0.3.1 executable was not found.")
    binary = str(Path(binary).resolve())

    user = {"role": "user", "content": message}
    stub_options = {}
    input_packet = None
    if snapshot_mode:
        input_packet = picoclaw_snapshot.encode({"message": message, "prior": prior})
        if len(input_packet) > picoclaw_snapshot.MAX_PACKET_BYTES:
            raise RuntimeError("The PicoClaw native input packet exceeds its size limit.")
        command = [binary]
        restored = len(prior["messages"]) if prior is not None else 0
        stub_options = {"native_picoclaw": True, "native_snapshot": prior}
    else:
        history = [
            {"role": item["role"], "content": item["content"]}
            for turn in turns
            for item in turn["payload"]["messages"]
        ]
        prompt = JSON_PROMPT_MARKER + "\n" + json.dumps({"history": history, "message": message}, ensure_ascii=False)
        command = [binary, "--no-color", "agent", "--session", SESSION_KEY, f"--message={prompt}"]
        restored = len(history)

    memory_tools = {} if memory is None else {
        "workspace_tools": TOOLS, "workspace_dispatch": memory.dispatch,
    }
    bridge_tools = {} if memory is None else {"tool_bridge": memory}
    enabled_tools = ["mcp_demo_conversation_stats", *(NATIVE_NAMES.values() if memory is not None else ())]

    with (
        TemporaryDirectory(prefix="picoclaw-demo-", dir=workspace.root if workspace else None) as directory,
        openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=True,
                    **bridge_tools, **stub_options) as base_url,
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
        model_config = {
            "model_name": "demo-model",
            "provider": "openai",
            "model": "demo-model",
            "api_base": base_url,
        }
        if snapshot_mode:
            model_config["enabled"] = True
            # v3 separates even the synthetic loopback key from its public configuration.
            security = config_dir / ".security.yml"
            security.touch(mode=0o600)
            security.write_text("model_list:\n  demo-model:0:\n    api_keys:\n      - local-demo\n", encoding="utf-8")
        else:
            model_config["api_key"] = "local-demo"
        config.write_text(
            json.dumps({
                "version": 3 if snapshot_mode else 0,
                "agents": {"defaults": {
                    "workspace": str(sandbox),
                    "model_name": "demo-model",
                    "restrict_to_workspace": True,
                    "context_window": 131072,
                    "max_tokens": 1024,
                }},
                "model_list": [model_config],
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
                command, input=input_packet,
                cwd=sandbox,
                env={
                    "HOME": str(home),
                    "PATH": os.defpath,
                    "PICOCLAW_CONFIG": str(config),
                    "TERM": "dumb",
                    "TMPDIR": str(scratch),
                },
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL if snapshot_mode else subprocess.PIPE,
                timeout=20,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("PicoClaw did not finish the turn in time.") from error
        if result.returncode:
            raise RuntimeError(f"PicoClaw exited with status {result.returncode}.")
        state = None
        if snapshot_mode:
            response, state = _snapshot_result(result.stdout)
        else:
            marker = "\n🦞 ".encode()
            _, separator, response = result.stdout.rpartition(marker)
            if not separator or not response.strip():
                raise RuntimeError("PicoClaw did not return a reply.")
            response = response.decode().strip()
        reply = {"role": "assistant", "content": response}
        if trace is not None:
            trace("PicoClaw", "Complete native turn", {
                "source": "native session runner" if snapshot_mode else "native console response",
                "outcome": "success",
                "restoredMessages": restored,
            })

    return f"picoclaw:{uuid4()}", {"messages": [user, reply]}, state


def _snapshot_result(data):
    if len(data) > picoclaw_snapshot.MAX_PACKET_BYTES:
        raise RuntimeError("The PicoClaw native output packet exceeds its size limit.")
    try:
        result = json.loads(data)
        if (not isinstance(result, dict) or result.keys() != {"reply", "state"}
                or not isinstance(result["reply"], str) or not result["reply"].strip()):
            raise ValueError
        picoclaw_snapshot.validate_snapshot(result["state"])
    except (TypeError, ValueError, OverflowError, RecursionError):
        raise RuntimeError("PicoClaw returned an invalid completed session snapshot.") from None
    return result["reply"].strip(), result["state"]
