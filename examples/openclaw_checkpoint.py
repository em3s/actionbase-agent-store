"""Restore a completed OpenClaw session and run one turn with the detached launcher."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

from claw_adapters.demo_tool import demo_tool_server
from claw_adapters.openclaw_memory import NATIVE_NAMES, TOOLS, ResidentMemory, commit_resident_memory
from claw_adapters.stub_model import openai_stub
from nanobot_checkpoint import CheckpointError, MAX_CHAIN_SECONDS, SessionCheckpointTransport, _encode, checkpoint_attachment
from openclaw_snapshot import FORMAT, MAX_STATE_BYTES, validate_snapshot


class OpenClawCheckpointTransport(SessionCheckpointTransport):
    runtime = "openclaw"
    format = FORMAT
    state_bytes = MAX_STATE_BYTES

    def load_snapshot(self, through_turn):
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native OpenClaw history is outside the supported window.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted OpenClaw turn is unavailable for native restore.")
        state = self._read_state(through_turn, self._display_event(history[0], through_turn), deadline)
        checkpoint_attachment(self.runtime, state)
        return state


def _config(model_url, tool_url, *, memory_enabled=False):
    names = tuple(NATIVE_NAMES) if memory_enabled else ()
    return {
        "agents": {"defaults": {"model": {"primary": "local/demo-model"}, "contextInjection": "never"}},
        "plugins": {"enabled": False},
        "tools": {"allow": ["demo__conversation_stats", *(NATIVE_NAMES[name] for name in names)], "toolSearch": False},
        "mcp": {"servers": {"demo": {"transport": "streamable-http", "url": tool_url, "enabled": True,
                                     "toolFilter": {"include": ["conversation_stats", *names]}}}},
        "models": {"providers": {"local": {
            "baseUrl": model_url, "api": "openai-completions", "apiKey": "local-demo",
            "models": [{"id": "demo-model", "name": "Agent Store demo model", "reasoning": False,
                        "input": ["text"], "contextWindow": 65536, "maxTokens": 1024,
                        "compat": {"supportsTools": True}}],
        }}},
    }


def _unique_fields(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("Duplicate OpenClaw result field.")
    return value


def _verify_completion(state, prior, message, reply, memory=None):
    entries = state["entries"]
    if prior is not None and entries[:len(prior["entries"])] != prior["entries"]:
        raise ValueError("OpenClaw rewrote a committed checkpoint.")
    new = entries[len(prior["entries"]) if prior else 1:]
    messages = [entry["message"] for entry in new if entry["type"] == "message"]
    users = [row["content"] for row in messages if row["role"] == "user"]
    last = messages[-1] if messages else {}
    if (users != [message] or last.get("role") != "assistant"
            or "".join(block["text"] for block in last["content"]) != reply):
        raise ValueError("OpenClaw did not complete the requested turn.")
    if memory is not None:
        memory.verify_completion(messages)


def run_snapshot_turn(message, turns, executable, *, prior=None, provider=None, trace=None, workspace=None,
                      workspace_access=None):
    """Send only a bounded prior snapshot to the isolated OpenClaw turn launcher."""
    if not isinstance(message, str) or not message.strip():
        raise ValueError("OpenClaw requires a nonempty user message.")
    if prior is not None:
        validate_snapshot(prior)
    command = shutil.which(executable)
    if command is None:
        raise RuntimeError("OpenClaw checkpoint launcher not found.")
    memory = None
    if workspace_access is not None:
        if provider is None or workspace is None:
            raise ValueError("OpenClaw resident memory requires live inference and admitted workspace access.")
        memory = ResidentMemory(workspace.files, command, trace)

    with TemporaryDirectory(prefix="agent-store-native-openclaw-", dir=workspace.root if workspace else None) as directory:
        root = Path(directory)
        home, scratch, temporary = root / "home", root / "workspace", root / "tmp"
        for child in (home, scratch, temporary):
            child.mkdir()
        env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "HOME": str(home),
            "TMPDIR": str(temporary),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
            "OPENCLAW_HOME": str(home),
            "OPENCLAW_STATE_DIR": str(root / "state"),
            "OPENCLAW_CONFIG_PATH": str(root / "openclaw.json"),
        }
        memory_tools = {}
        if memory is not None:
            memory.environment = env
            memory_tools = {"workspace_tools": TOOLS, "workspace_dispatch": memory.dispatch}
        try:
            with (
                openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace,
                            tools_enabled=True, native_openclaw=True, native_snapshot=prior,
                            tool_bridge=memory) as model_url,
                demo_tool_server(turns, trace, native_name="demo__conversation_stats", **memory_tools) as tool_url,
            ):
                config = _config(model_url, tool_url, memory_enabled=memory is not None)
                (root / "openclaw.json").write_bytes(_encode(config))
                with (root / "reply").open("w+b") as output:
                    subprocess.run(
                        [str(Path(command).resolve())], input=_encode({"message": message, "prior": prior}),
                        stdout=output, stderr=subprocess.DEVNULL, env=env, cwd=scratch, timeout=20, check=True,
                    )
                    output.seek(0)
                    response = output.read(2 * MAX_STATE_BYTES + 1)
            if len(response) > 2 * MAX_STATE_BYTES:
                raise ValueError
            packet = json.loads(response.decode("utf-8"), object_pairs_hook=_unique_fields)
            if not isinstance(packet, dict) or packet.keys() != {"reply", "state"}:
                raise ValueError
            reply, state = packet["reply"], packet["state"]
            if not isinstance(reply, str) or not reply.strip() or len(reply.encode("utf-8")) > MAX_STATE_BYTES:
                raise ValueError
            validate_snapshot(state)
            _verify_completion(state, prior, message, reply, memory)
            if provider is not None and provider.api_key and (
                provider.api_key in reply or provider.api_key.encode() in _encode(state)
            ):
                raise ValueError
        except (OSError, subprocess.SubprocessError, UnicodeError, ValueError, RecursionError, OverflowError):
            raise RuntimeError("The native OpenClaw turn did not return a valid completed session.") from None

    receipt = None
    if memory is not None:
        receipt = commit_resident_memory(memory, workspace, provider, trace,
                                         workspace_access.read, workspace_access.replace)
    return f"openclaw:{uuid4()}", {"messages": [
        {"role": "user", "content": message},
        {"role": "assistant", "content": reply},
    ]}, receipt, state
