"""Private completed Browser Use transport and subprocess adapter for the synthetic demo."""

from io import BytesIO
import os
from pathlib import Path
import subprocess
from time import monotonic
from uuid import uuid4

from browser_use_runtime import (
    CATALOG_TEXT, DETAILS_TEXT, FORMAT, MAX_PAYLOAD_BYTES, _encode, _read_json, validate_snapshot,
)
from nanobot_checkpoint import CheckpointError, MAX_CHAIN_SECONDS, SessionCheckpointTransport, _browser_use_snapshot


RUNTIME = "browser-use"
MAX_STATE_BYTES = MAX_PAYLOAD_BYTES
RUNNER = Path(__file__).with_name("browser_use_runtime.py")
CATALOG_PROMPT = "Open the synthetic catalog."
DETAILS_PROMPT = "Continue to the selected item details."


class BrowserUseCheckpointTransport(SessionCheckpointTransport):
    """Restore one exact committed workflow checkpoint before a fresh worker."""

    runtime = RUNTIME
    format = FORMAT
    state_bytes = MAX_STATE_BYTES
    max_turns = 2

    def load_snapshot(self, through_turn):
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This Browser Use workflow has two steps.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted Browser Use task is unavailable for restore.")
        event_id = self._display_event(history[0], through_turn)
        state = self._read_state(through_turn, event_id, deadline)
        _browser_use_snapshot(state)
        if state["task"]["stage"] != ("catalog", "details")[through_turn - 1]:
            raise CheckpointError(409, "stale", "The Browser Use checkpoint does not match its stage.")
        return state


def validate_prompt(message, through_turn):
    if type(through_turn) is int and (through_turn, message) in ((0, CATALOG_PROMPT), (1, DETAILS_PROMPT)):
        return
    raise ValueError("Use the Browser Use sample prompt for the current workflow step.")


def run_snapshot_turn(message, executable, *, prior=None, trace=None):
    """Run the installed fixture-only Browser Use worker with one private checkpoint."""
    validate_prompt(message, int(prior is not None))
    if prior is not None:
        validate_snapshot(prior)
        if prior["task"]["stage"] != "catalog":
            raise ValueError("Only a completed catalog can resume this Browser Use workflow.")
    # The executable is the operator-configured Python with the pinned dependencies.
    result = subprocess.run(
        [executable, str(RUNNER)], input=_encode({"checkpoint": prior}), capture_output=True,
        env={"PATH": os.environ.get("PATH", os.defpath)}, timeout=25,
    )
    if result.returncode != 0 or result.stderr or result.stdout.count(b"\n") != 1:
        raise RuntimeError("The Browser Use worker did not complete the task.")
    packet = _read_json(BytesIO(result.stdout))
    if not isinstance(packet, dict) or packet.keys() != {"result", "checkpoint", "trace"}:
        raise RuntimeError("The Browser Use worker returned an invalid result.")
    checkpoint = packet["checkpoint"]
    validate_snapshot(checkpoint)
    stage, text = ("catalog", CATALOG_TEXT) if prior is None else ("details", DETAILS_TEXT)
    if (checkpoint["task"]["stage"] != stage or packet["result"] != {"stage": stage, "text": text}
            or (prior is not None and checkpoint["storage"] != prior["storage"])):
        raise RuntimeError("The Browser Use worker did not confirm the expected stage.")
    events = packet["trace"]
    if not isinstance(events, list) or not all(
        isinstance(event, dict) and event.keys() == {"component", "operation", "detail"}
        and isinstance(event["component"], str) and isinstance(event["operation"], str)
        and isinstance(event["detail"], dict) for event in events
    ):
        raise RuntimeError("The Browser Use worker returned invalid tool observations.")
    if trace is not None:
        for event in events:
            trace(event["component"], event["operation"], event["detail"])
    payload = {"messages": [{"role": "user", "content": message}, {"role": "assistant", "content": text}]}
    return f"browser-use:{uuid4()}", payload, None, checkpoint
