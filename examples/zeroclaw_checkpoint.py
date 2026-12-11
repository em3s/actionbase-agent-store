"""Run and restore a completed native ZeroClaw turn with the pinned launcher."""

import json
import os
from pathlib import Path
from shutil import which
from stat import S_ISREG
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

from claw_adapters.demo_tool import demo_tool_server
from claw_adapters.stub_model import openai_stub
from nanobot_checkpoint import (
    CheckpointError, MAX_CHAIN_SECONDS, SessionCheckpointTransport, _encode, checkpoint_attachment,
)
from zeroclaw_snapshot import FORMAT, MAX_STATE_BYTES, TOOL_NAME, unique_fields, validate_snapshot


MAX_NATIVE_FILE_BYTES = 256 * 1024


class ZeroClawCheckpointTransport(SessionCheckpointTransport):
    runtime = "zeroclaw"
    format = FORMAT
    state_bytes = MAX_STATE_BYTES

    def load_snapshot(self, through_turn):
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native ZeroClaw history is outside the supported window.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted ZeroClaw turn is unavailable for native restore.")
        event_id = self._display_event(history[0], through_turn)
        state = self._read_state(through_turn, event_id, deadline)
        checkpoint_attachment(self.runtime, state)
        return state


def _completed(path, prior, message):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as snapshot:
        if not S_ISREG(os.fstat(snapshot.fileno()).st_mode):
            raise ValueError("Invalid ZeroClaw native session file.")
        data = snapshot.read(MAX_NATIVE_FILE_BYTES + 1)
    if len(data) > MAX_NATIVE_FILE_BYTES:
        raise ValueError("ZeroClaw native file exceeds its size limit.")
    state = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    if (not isinstance(state, dict) or state.keys() != {"version", "history", "history_has_trim_breadcrumb"}
            or not isinstance(state["history"], list) or not state["history"]
            or not isinstance(state["history"][0], dict) or state["history"][0].get("role") != "system"):
        raise ValueError("Invalid ZeroClaw native session file.")
    state = state | {"format": FORMAT, "history": state["history"][1:]}
    frames = validate_snapshot(state)
    previous = prior["history"] if prior is not None else []
    if state["history"][:len(previous)] != previous:
        raise ValueError("ZeroClaw rewrote a prior native session frame.")
    current = frames[len(previous):]
    if (not current or [row["content"] for row in current if row["role"] == "user"] != [message]
            or current[0] != {"role": "user", "content": message} or current[-1]["role"] != "assistant"):
        raise ValueError("ZeroClaw did not complete the requested turn.")
    return current[-1]["content"], state


def run_snapshot_turn(message, turns, executable, *, prior=None, provider=None, trace=None, workspace=None):
    if not isinstance(message, str) or not message.strip():
        raise ValueError("ZeroClaw requires a nonempty user message.")
    if prior is not None:
        validate_snapshot(prior)
    command = which(executable)
    if command is None:
        raise RuntimeError("ZeroClaw checkpoint launcher not found.")
    with TemporaryDirectory(prefix="agent-store-native-zeroclaw-", dir=workspace.root if workspace else None) as directory:
        root = Path(directory)
        config, home, scratch, temporary = (root / name for name in ("config", "home", "workspace", "tmp"))
        for child in (config, home, scratch, temporary):
            child.mkdir()
        path = root / "session.json"
        if prior is not None:
            path.write_bytes(_encode({key: value for key, value in prior.items() if key != "format"}))
        env = {
            "PATH": os.defpath,
            "HOME": str(home),
            "TMPDIR": str(temporary),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
        }
        try:
            with (
                openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=True,
                            native_zeroclaw=True, native_snapshot=prior) as model_url,
                demo_tool_server(turns, trace, native_name=TOOL_NAME) as tool_url,
            ):
                (config / "config.toml").write_text(f'''schema_version = 4

[channels]
session_persistence = false
session_backend = "jsonl"

[providers.models.custom.demo]
uri = "{model_url}"
model = "demo-model"
api_key = "fixture-only"
native_tools = true

[runtime_profiles.demo]
agentic = true
max_tool_iterations = 3

[risk_profiles.demo]
allowed_tools = ["{TOOL_NAME}"]
auto_approve = ["{TOOL_NAME}"]

[[mcp.servers]]
name = "demo"
transport = "http"
url = "{tool_url}"

[mcp_bundles.demo]
servers = ["demo"]

[agents.demo]
model_provider = "custom.demo"
runtime_profile = "demo"
risk_profile = "demo"
mcp_bundles = ["demo"]

[agents.demo.memory]
backend = "none"
''', encoding="utf-8")
                subprocess.run(
                    [str(Path(command).resolve()), "--config-dir", str(config), "agent", "--agent", "demo",
                     "--session-state-file", str(path), "--message=" + message],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    cwd=scratch, env=env, timeout=30, check=True,
                )
                reply, state = _completed(path, prior, message)
                exported = _encode(state)
                if str(root).encode() in exported or (
                        provider is not None and provider.api_key and provider.api_key.encode() in exported):
                    raise ValueError("ZeroClaw returned host metadata in its native session.")
        except (OSError, subprocess.SubprocessError, UnicodeError, ValueError, RecursionError, OverflowError):
            raise RuntimeError("The native ZeroClaw turn did not return a valid completed session.") from None
    payload = {"messages": [{"role": "user", "content": message}, {"role": "assistant", "content": reply}]}
    return f"zeroclaw:{uuid4()}", payload, None, state
