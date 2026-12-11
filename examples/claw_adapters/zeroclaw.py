"""Run a ZeroClaw v0.9.0 demo turn with restored Agent Store history."""

from contextlib import nullcontext
import json
import os
from pathlib import Path
from shutil import which
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from .demo_tool import demo_tool_server
from .stub_model import openai_stub
from .zeroclaw_memory import ActionbaseMemory, MemoryToolBridge, NATIVE_NAMES, SERVER_NAME, memory_tool_server


NATIVE_ACTIONS = {
    ("provider", "send"): "Submit model request",
    ("provider", "receive"): "Receive model response",
    ("agent", "complete"): "Complete native turn",
}


def _observe_runtime(path, trace):
    if trace is None:
        return
    try:
        with path.open(encoding="utf-8") as events:
            for line in events:
                try:
                    event = json.loads(line).get("event")
                except (AttributeError, ValueError):
                    continue
                if not isinstance(event, dict):
                    continue
                category, action = event.get("category"), event.get("action")
                if not isinstance(category, str) or not isinstance(action, str):
                    continue
                label = NATIVE_ACTIONS.get((category, action))
                if label:
                    detail = {"source": "native runtime trace"}
                    if event.get("outcome") in ("success", "error"):
                        detail["outcome"] = event["outcome"]
                    trace("ZeroClaw", label, detail)
    except (OSError, UnicodeError):
        # Tracing is optional. A missing trace cannot invalidate a completed turn.
        pass


def run_memory_turn(message, turns, executable, *, provider=None, trace=None, workspace=None, memory_url,
                    write_memory=None):
    memory = ActionbaseMemory(memory_url, write_memory=write_memory) if provider is not None else None
    return run_turn(message, turns, executable, provider=provider, trace=trace, workspace=workspace, memory=memory)


def run_turn(message: str, turns: list[dict], executable: str, *,
             provider=None, trace=None, workspace=None, memory=None) -> tuple[str, dict]:
    binary = which(executable)
    if binary is None:
        raise RuntimeError("ZeroClaw v0.9.0 executable was not found")
    history = [
        {"role": item["role"], "content": item["content"]}
        for turn in turns
        for item in turn["payload"]["messages"]
    ]
    prompt = "Demo conversation input (JSON):\n" + json.dumps(
        {"history": history, "message": message}, ensure_ascii=False,
    )
    bridge = MemoryToolBridge(memory, trace) if provider is not None and memory is not None else None
    selected_tools = ["demo__conversation_stats", *NATIVE_NAMES.values()] if bridge else ["demo__conversation_stats"]
    mcp_names = ["demo", SERVER_NAME] if bridge else ["demo"]
    supplemental = {"tool_bridge": bridge} if bridge else {}
    with (
        TemporaryDirectory(prefix="zeroclaw-agent-store-") as directory,
        openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace,
                    tools_enabled=True, **supplemental) as base_url,
        demo_tool_server(turns, trace, native_name="demo__conversation_stats") as tool_url,
        (memory_tool_server(bridge) if bridge else nullcontext()) as memory_tool_url,
    ):
        root = Path(directory)
        config = root / "config"
        workdir = root / "workspace"
        config.mkdir()
        workdir.mkdir()
        memory_mcp = f'''
[[mcp.servers]]
name = "{SERVER_NAME}"
transport = "http"
url = "{memory_tool_url}"
''' if memory_tool_url else ""
        (config / "config.toml").write_text(f'''schema_version = 4

[providers.models.custom.demo]
uri = "{base_url}"
model = "demo-model"
api_key = "fixture-only"
native_tools = true

[runtime_profiles.demo]
agentic = true
max_tool_iterations = 3

[risk_profiles.demo]
allowed_tools = {json.dumps(selected_tools)}
auto_approve = {json.dumps(selected_tools)}

[[mcp.servers]]
name = "demo"
transport = "http"
url = "{tool_url}"
{memory_mcp}
[mcp_bundles.demo]
servers = {json.dumps(mcp_names)}

[agents.demo]
model_provider = "custom.demo"
runtime_profile = "demo"
risk_profile = "demo"
mcp_bundles = ["demo"]

[agents.demo.memory]
backend = "none"
''', encoding="utf-8")
        environment = {key: os.environ[key] for key in ("PATH", "LANG", "SYSTEMROOT") if key in os.environ}
        environment.update({
            "HOME": directory, "XDG_CONFIG_HOME": str(root / "xdg-config"),
            "XDG_DATA_HOME": str(root / "xdg-data"), "XDG_CACHE_HOME": str(root / "xdg-cache"),
        })
        try:
            completed = subprocess.run(
                [str(Path(binary).resolve()), "--config-dir", str(config), "agent",
                 "--agent", "demo", "--message", prompt],
                cwd=workdir, capture_output=True, text=True, timeout=20, env=environment,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise RuntimeError("ZeroClaw did not complete the demo turn") from error
        _observe_runtime(config / "data" / "state" / "runtime-trace.jsonl", trace)

    if bridge is not None and bridge.failed:
        raise RuntimeError("ZeroClaw could not complete its Actionbase memory operation.")
    reply = completed.stdout.strip()
    if completed.returncode != 0 or not reply:
        raise RuntimeError("ZeroClaw did not complete the demo turn")
    return f"zeroclaw:{uuid4()}", {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": reply},
    ]}
