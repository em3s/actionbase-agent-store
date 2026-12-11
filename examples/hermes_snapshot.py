"""Validate the bounded completed-session format for Hermes Agent 1.0.0."""

import json
import math
import re


FORMAT = "hermes-1.0.0-snapshot-v1"
MAX_STATE_BYTES = 128 * 1024
MAX_MESSAGES = 256
TOOL_NAME = "conversation_stats"
SESSION_ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9a-f]{6}")
CALL_ID = re.compile(r"[A-Za-z0-9_:-]{1,128}")
MESSAGE_FIELDS = {"role", "content", "timestamp"}


def _require(condition):
    if not condition:
        raise ValueError("Invalid completed Hermes checkpoint.")


def _fields(row, keys):
    return isinstance(row, dict) and row.keys() == keys


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def unique_fields(pairs):
    document = dict(pairs)
    _require(len(document) == len(pairs))
    return document


def stats_call(call):
    _require(_fields(call, {"id", "type", "function"}) and _matches(CALL_ID, call["id"])
             and call["type"] == "function" and _fields(call["function"], {"name", "arguments"})
             and call["function"]["name"] == TOOL_NAME)
    encoded = call["function"]["arguments"]
    _require(isinstance(encoded, str) and 0 < len(encoded) <= 128)
    args = json.loads(encoded, object_pairs_hook=unique_fields)
    _require(isinstance(args, dict) and args.keys() <= {"last_n"})
    count = args.get("last_n", 20)
    _require(type(count) is int and 1 <= count <= 20)
    return call["id"], args


def validate_snapshot(state):
    _require(_fields(state, {"format", "sessionId", "messages"}) and state["format"] == FORMAT
             and _matches(SESSION_ID, state["sessionId"]) and isinstance(state["messages"], list)
             and bool(state["messages"]))
    if len(state["messages"]) > MAX_MESSAGES:
        raise OverflowError("Hermes checkpoint message limit exceeded.")
    encoded = json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_STATE_BYTES:
        raise OverflowError("Hermes checkpoint byte limit exceeded.")

    active, pending = False, set()
    for row in state["messages"]:
        _require(isinstance(row, dict))
        timestamp = row.get("timestamp")
        _require(type(timestamp) in (int, float) and 0 <= timestamp <= 1.7976931348623157e308
                 and math.isfinite(timestamp) and isinstance(row.get("content"), str))
        role = row.get("role")
        if role == "user":
            _require(not active and _fields(row, MESSAGE_FIELDS))
            active = True
        elif role == "assistant":
            _require(active and not pending)
            fields = MESSAGE_FIELDS | {"finish_reason"}
            if row.get("finish_reason") == "tool_calls":
                _require(_fields(row, fields | {"tool_calls"}) and isinstance(row["tool_calls"], list) and bool(row["tool_calls"]))
                for call in row["tool_calls"]:
                    identity, _ = stats_call(call)
                    _require(identity not in pending)
                    pending.add(identity)
            else:
                _require(_fields(row, fields) and row["finish_reason"] == "stop" and bool(row["content"].strip()))
                active = False
        else:
            _require(role == "tool" and _fields(row, MESSAGE_FIELDS | {"name", "tool_name", "tool_call_id"})
                     and row["name"] == row["tool_name"] == TOOL_NAME
                     and _matches(CALL_ID, row["tool_call_id"]) and row["tool_call_id"] in pending)
            pending.remove(row["tool_call_id"])
    _require(not active and not pending)


def _provider_frame(row):
    role, content = row.get("role"), row.get("content")
    _require(role in ("user", "assistant", "tool"))
    _require(isinstance(content, str) or (role == "assistant" and content is None))
    calls = row.get("tool_calls", [])
    _require(isinstance(calls, list) and (not calls or role == "assistant"))
    frame = {"role": role, "content": (content or None) if calls else content}
    if role == "tool":
        _require(_matches(CALL_ID, row.get("tool_call_id")) and row.get("name", TOOL_NAME) == TOOL_NAME)
        frame["tool_call_id"] = row["tool_call_id"]
    else:
        _require(not row.get("tool_call_id"))
    if calls:
        frame["tool_calls"] = []
        for call in calls:
            identity, args = stats_call(call)
            frame["tool_calls"].append({"id": identity, "type": "function", "function": {
                "name": TOOL_NAME, "arguments": json.dumps(args, sort_keys=True),
            }})
    return frame


def provider_context(messages, snapshot, message):
    """Verify the actual native provider history and remove runtime-only fields."""
    _require(isinstance(messages, list) and all(isinstance(row, dict) for row in messages))
    actual = [_provider_frame(row) for row in messages if row.get("role") != "system"]
    prior = [_provider_frame(row) for row in snapshot["messages"]] if snapshot is not None else []
    prefix = [*prior, {"role": "user", "content": message}]
    _require(actual[:len(prefix)] == prefix)
    return actual[len(prefix):], actual
