"""Run and restore the completed native state of a pinned Hermes Agent turn."""

import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic

from claw_adapters.demo_tool import demo_tool_server
from claw_adapters.stub_model import openai_stub
from hermes_snapshot import FORMAT, MAX_STATE_BYTES, unique_fields, validate_snapshot
from nanobot_checkpoint import (
    CheckpointError, MAX_CHAIN_SECONDS, SessionCheckpointTransport, _encode, _event_id, checkpoint_attachment,
)


MAX_PACKET_BYTES = 256 * 1024


class HermesCheckpointTransport(SessionCheckpointTransport):
    runtime = "hermes"
    format = FORMAT
    state_bytes = MAX_STATE_BYTES

    def load_snapshot(self, through_turn):
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native Hermes history is outside the supported window.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted Hermes turn is unavailable for native restore.")
        event_id = self._display_event(history[0], through_turn)
        state = self._read_state(through_turn, event_id, deadline)
        checkpoint_attachment(self.runtime, state)
        return state


def _completed(packet, prior, message):
    if not isinstance(packet, dict) or packet.keys() != {"reply", "state", "turnId"}:
        raise ValueError("Invalid Hermes completed turn.")
    reply, state, turn_id = packet["reply"], packet["state"], packet["turnId"]
    if not isinstance(reply, str) or not reply.strip() or not isinstance(turn_id, str):
        raise ValueError("Invalid Hermes reply.")
    if not _event_id(f"hermes:{turn_id}") or not turn_id:
        raise ValueError("Invalid Hermes turn ID.")
    validate_snapshot(state)
    start = len(prior["messages"]) if prior is not None else 0
    if prior is not None and (state["sessionId"] != prior["sessionId"] or state["messages"][:start] != prior["messages"]):
        raise ValueError("Hermes rewrote a completed checkpoint.")
    messages = state["messages"][start:]
    if ([row["content"] for row in messages if row["role"] == "user"] != [message]
            or messages[-1]["role"] != "assistant" or messages[-1]["content"] != reply):
        raise ValueError("Hermes did not complete the requested turn.")
    return reply, state, turn_id


def run_snapshot_turn(message, turns, executable, *, prior=None, provider=None, trace=None, workspace=None):
    """Use a fresh fixed-scope Hermes process and a single Actionbase snapshot."""
    if not isinstance(message, str) or not message.strip():
        raise ValueError("Hermes requires a nonempty user message.")
    if prior is not None:
        validate_snapshot(prior)
    command = shutil.which(executable)
    if command is None:
        raise RuntimeError("Hermes checkpoint launcher not found.")
    with TemporaryDirectory(prefix="agent-store-native-hermes-", dir=workspace.root if workspace else None) as directory:
        root = Path(directory)
        home, scratch, temporary = root / "home", root / "workspace", root / "tmp"
        for child in (home, scratch, temporary):
            child.mkdir()
        env = {
            "PATH": os.defpath,
            "HOME": str(home),
            "TMPDIR": str(temporary),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
            "HERMES_HOME": str(home / ".hermes"),
        }
        try:
            with (
                openai_stub(message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=True,
                            native_hermes=True, native_snapshot=prior) as model_url,
                demo_tool_server(turns, trace) as tool_url,
            ):
                request = _encode({"message": message, "prior": prior, "base_url": model_url, "tool_url": tool_url})
                if len(request) > MAX_PACKET_BYTES:
                    raise ValueError("The Hermes turn exceeds its request limit.")
                with (root / "reply").open("w+b") as output:
                    subprocess.run(
                        [os.path.abspath(command)], input=request, stdout=output, stderr=subprocess.DEVNULL,
                        env=env, cwd=scratch, timeout=25, check=True,
                    )
                    output.seek(0)
                    response = output.read(MAX_PACKET_BYTES + 1)
            if len(response) > MAX_PACKET_BYTES:
                raise ValueError("The Hermes turn exceeds its response limit.")
            packet = json.loads(response.decode("utf-8"), object_pairs_hook=unique_fields)
            reply, state, turn_id = _completed(packet, prior, message)
            if provider is not None and provider.api_key and (
                provider.api_key in reply or provider.api_key.encode() in _encode(state)
            ):
                raise ValueError("Invalid Hermes reply.")
        except (OSError, subprocess.SubprocessError, UnicodeError, ValueError, RecursionError, OverflowError):
            raise RuntimeError("The native Hermes turn did not return a valid completed session.") from None
    payload = {"messages": [{"role": "user", "content": message}, {"role": "assistant", "content": reply}]}
    return f"hermes:{turn_id}", payload, None, state
