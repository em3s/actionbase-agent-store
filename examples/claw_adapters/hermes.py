"""Run a turn in a local Hermes Agent v1.0.0 installation."""

from contextlib import nullcontext, redirect_stdout
from dataclasses import replace
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.request import Request, urlopen


# The provider receives the exact registered Hermes schema from the child.
MEMORY_TOOL_SPEC = {
    "name": "memory",
    "description": "Add, patch, or remove entries in the agent's notes or the user profile.",
    "parameters": {
        "type": "object",
        "properties": {
            "target": {"type": "string", "enum": ["memory", "user"]},
            "operations": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["add", "patch", "remove"]},
                        "content": {"type": "string"},
                        "old_text": {"type": "string"},
                    },
                    "required": ["action"],
                    "additionalProperties": False,
                },
            },
        },
        "required": ["target", "operations"],
    },
}


def run_turn(message, turns, executable, *, provider=None, trace=None, workspace=None, memory=None):
    """Record the lifecycle of the real runtime invocation."""
    started = monotonic()
    if trace is not None:
        trace("Runtime", "Adapter started", {"runtime": "Hermes"})
    try:
        event_id, payload = _run_turn(
            message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory,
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


def run_workspace_turn(message, turns, executable, *, provider=None, trace=None, workspace,
                       read_workspace, replace_workspace):
    if provider is None:
        event_id, payload = run_turn(message, turns, executable, trace=trace, workspace=workspace)
        return event_id, payload, None
    initial = dict(workspace.files)
    profile = replace(workspace, files={name: text for name, text in initial.items()
                                        if name not in {"MEMORY.md", "USER.md"}})
    changes = {}
    event_id, payload = run_turn(
        message, turns, executable, provider=provider, trace=trace, workspace=profile,
        memory=(initial, changes),
    )
    if not changes:
        return event_id, payload, None
    if changes.keys() - {"MEMORY.md", "USER.md"} or any(not isinstance(text, str) for text in changes.values()):
        raise RuntimeError("Hermes returned an invalid workspace update.")
    if any(provider.api_key in text for text in changes.values()):
        raise RuntimeError("Hermes could not save the workspace update.")
    current = read_workspace()
    if current != {"revision": workspace.revision, "files": initial}:
        raise RuntimeError("The Actionbase workspace changed during the Hermes turn.")
    files = initial | changes
    updated = replace_workspace({"revision": workspace.revision, "files": files})
    revision = workspace.revision + 1
    if updated != {"revision": revision, "files": files}:
        raise RuntimeError("Actionbase did not confirm the Hermes workspace update.")
    receipt = {"revision": revision, "files": sorted(changes)}
    if trace is not None:
        trace("Runtime", "Commit Actionbase workspace", receipt)
    return event_id, payload, receipt


def _run_turn(message, turns, executable, *, provider=None, trace=None, workspace=None, memory=None):
    from .demo_tool import demo_tool_server
    from .hermes_context import memory_context_server
    from .stub_model import openai_stub

    python = shutil.which(executable)
    if not python:
        raise RuntimeError("Set the Hermes executable to its installed Python interpreter.")
    history = [item for turn in turns for item in turn["payload"]["messages"]]
    profile = workspace.model_messages([]) if workspace is not None else []
    prompt = "\n".join(item["content"] for item in profile if item.get("role") == "system")
    with (
        TemporaryDirectory(prefix="hermes-demo-") as home,
        (memory_context_server() if memory is not None else nullcontext((None, None))) as (context_url, context),
        openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace,
                    tools_enabled=True, native_memory_context=context) as base_url,
        demo_tool_server(turns, trace) as tool_url,
    ):
        hermes_home = Path(home, ".hermes")
        hermes_home.mkdir()
        Path(hermes_home, "config.yaml").write_text(json.dumps({
            "_config_version": 50,
            "tools": {"tool_search": {"enabled": "off"}},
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
            "TMPDIR": home,
        }
        try:
            result = subprocess.run(
                [os.path.abspath(python), "-I", str(Path(__file__).resolve())],
                input=json.dumps({
                    "base_url": base_url, "message": message, "history": history,
                    "tool_url": tool_url, "profile": prompt,
                    "memory": memory[0] if memory is not None else None, "context_url": context_url,
                }),
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                cwd=home,
                env=env,
                timeout=45,
                check=True,
            )
            turn = json.loads(result.stdout)
            if memory is not None:
                memory[1].update(turn['workspace_changes'])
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
    tool = runpy.run_path(str(Path(__file__).with_name("demo_tool.py")))
    name = tool["NAME"]
    def stats(arguments, **kwargs):
        payload = {"jsonrpc": "2.0", "id": kwargs.get("tool_call_id") or "hermes",
                   "method": "tools/call", "params": {"name": name, "arguments": arguments}}
        tool_request = Request(
            request["tool_url"], data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with urlopen(tool_request, timeout=5) as response:
            result = json.load(response)["result"]
        return result["content"][0]["text"]

    with redirect_stdout(sys.stderr):
        from run_agent import AIAgent
        from tools.registry import registry
        from unittest.mock import patch

        registry.register(
            name, "agent-store-demo", {
                "name": name, "description": tool["DESCRIPTION"], "parameters": tool["PARAMETERS"],
            }, stats,
        )
        documents = request["memory"]
        toolsets = ["agent-store-demo"]
        memory_options = nullcontext()
        if documents is not None:
            from tools import memory_tool
            factory = runpy.run_path(str(Path(__file__).with_name("hermes_memory.py")))["WorkspaceMemoryStore"]
            memory_options = patch.object(memory_tool, "MemoryStore", lambda **options: factory(documents, **options))
            toolsets.append("memory")
        with memory_options:
            agent = AIAgent(
                base_url=request["base_url"],
                api_key="local-placeholder",
                provider="custom",
                api_mode="chat_completions",
                model="demo-model",
                enabled_toolsets=toolsets,
                ephemeral_system_prompt=request["profile"] or None,
                quiet_mode=True,
                skip_context_files=True,
                skip_memory=True,
                skip_background_review=True,
                max_iterations=2,
            )
        if documents is not None:
            blocks = [agent._memory_store.format_for_system_prompt(target) for target in ("memory", "user")]
            with urlopen(Request(
                request["context_url"], data=json.dumps([block for block in blocks if block]).encode(),
                headers={"Content-Type": "application/json"}, method="POST",
            ), timeout=5):
                pass
        agent._persist_disabled = True
        try:
            result = agent.run_conversation(request["message"], conversation_history=request["history"])
        finally:
            agent.close()
    if not result["completed"] or not result["final_response"] or not result["turn_id"]:
        raise RuntimeError("Incomplete Hermes turn.")
    print(json.dumps({
        "turn_id": result["turn_id"], "reply": result["final_response"],
        "workspace_changes": agent._memory_store.changed if documents is not None else {},
    }))


if __name__ == "__main__":
    main()
