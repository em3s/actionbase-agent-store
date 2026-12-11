"""Wire bounds for completed PicoClaw v0.3.1 session snapshots."""

import json


FORMAT = "picoclaw-0.3.1-snapshot-v1"
MAX_STATE_BYTES = 128 * 1024
MAX_PACKET_BYTES = 256 * 1024
MAX_MESSAGES = 1024


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def validate_snapshot(state):
    if (not isinstance(state, dict) or state.keys() != {"format", "messages", "summary"}
            or state["format"] != FORMAT or not isinstance(state["summary"], str)
            or not isinstance(state["messages"], list)):
        raise ValueError("Invalid PicoClaw session snapshot.")
    messages = state["messages"]
    if len(messages) > MAX_MESSAGES:
        raise OverflowError("The PicoClaw session has too many messages.")
    for message in messages:
        if (not isinstance(message, dict) or message.get("role") not in ("user", "assistant", "tool")
                or not isinstance(message.get("content", ""), str) or message.get("media") or message.get("attachments")):
            raise ValueError("Invalid PicoClaw session message.")
    if len(encode(state)) > MAX_STATE_BYTES:
        raise OverflowError("The PicoClaw session snapshot exceeds its byte limit.")
