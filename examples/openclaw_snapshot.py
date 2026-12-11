"""Validate the portable completed-session subset of OpenClaw 2026.12.7."""

from datetime import datetime
import json
import math
import re


FORMAT = "openclaw-2026.12.7-snapshot-v1"
MAX_STATE_BYTES = 128 * 1024
MAX_ENTRIES = 256
MAX_SAFE_INTEGER = 2**53 - 1
ENTRY_FIELDS = {"type", "id", "parentId", "timestamp"}
USAGE = {"input", "output", "cacheRead", "cacheWrite", "totalTokens"}
COST = {"input", "output", "cacheRead", "cacheWrite", "total"}
TOOL_NAME = "demo__conversation_stats"
TOOLS = frozenset({TOOL_NAME, "demo__memory_get", "demo__write", "demo__edit"})
ENTRY_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
SESSION_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
TOOL_ID = re.compile(r"[A-Za-z0-9_:-]{1,128}")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")


def _require(condition):
    if not condition:
        raise ValueError("Invalid completed OpenClaw checkpoint.")


def _fields(row, keys):
    return isinstance(row, dict) and row.keys() == keys


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _timestamp(value):
    if not _matches(TIMESTAMP, value):
        return False
    try:
        datetime.fromisoformat(value)
    except ValueError:
        return False
    return True


def _nonnegative_int(value):
    return type(value) is int and 0 <= value <= MAX_SAFE_INTEGER


def _nonnegative_number(value):
    return _nonnegative_int(value) if type(value) is int else type(value) is float and value >= 0 and math.isfinite(value)


def _tool_arguments(name, args):
    if not isinstance(args, dict):
        return False
    if name == TOOL_NAME:
        last_n = args.get("last_n", 20)
        return args.keys() <= {"last_n"} and type(last_n) is int and 1 <= last_n <= 20
    if args.get("path") not in ("MEMORY.md", "USER.md"):
        return False
    if name == "demo__memory_get":
        return (args.keys() <= {"path", "from", "lines", "corpus"} and args.get("corpus", "memory") == "memory"
                and all(_nonnegative_int(args.get(key, 1)) and args.get(key, 1) >= 1 for key in ("from", "lines")))
    if name == "demo__write":
        return args.keys() == {"path", "content"} and isinstance(args["content"], str)
    return (name == "demo__edit" and args.keys() == {"path", "edits"} and isinstance(args["edits"], list)
            and bool(args["edits"]) and all(
                _fields(edit, {"oldText", "newText"}) and all(isinstance(value, str) for value in edit.values())
                for edit in args["edits"]
            ))


def _message(row, pending):
    _require(isinstance(row, dict) and _nonnegative_int(row.get("timestamp")))
    role, content = row.get("role"), row.get("content")
    common = {"role", "content", "timestamp"}
    if role == "user":
        _require(_fields(row, common) and not pending and isinstance(content, str))
        return False
    _require(isinstance(content, list))
    if role == "toolResult":
        _require(_fields(row, common | {"toolCallId", "toolName", "isError"})
                 and _matches(TOOL_ID, row["toolCallId"]) and row["toolCallId"] in pending
                 and row["toolName"] == pending[row["toolCallId"]] and type(row["isError"]) is bool)
        for block in content:
            _require(_fields(block, {"type", "text"}) and block["type"] == "text" and isinstance(block["text"], str))
        del pending[row["toolCallId"]]
        return False
    _require(role == "assistant" and not pending
             and _fields(row, common | {"api", "provider", "model", "stopReason", "usage"})
             and (row["api"], row["provider"], row["model"]) == ("openai-completions", "local", "demo-model")
             and row["stopReason"] in ("stop", "toolUse", "length"))
    usage = row["usage"]
    _require(_fields(usage, USAGE | {"cost"}) and _fields(usage["cost"], COST)
             and all(_nonnegative_int(usage[key]) for key in USAGE)
             and all(_nonnegative_number(usage["cost"][key]) for key in COST))
    for block in content:
        if _fields(block, {"type", "text"}) and block["type"] == "text":
            _require(isinstance(block["text"], str))
            continue
        _require(_fields(block, {"type", "id", "name", "arguments"}) and block["type"] == "toolCall"
                 and _matches(TOOL_ID, block["id"]) and block["id"] not in pending
                 and _tool_arguments(block["name"], block["arguments"]))
        pending[block["id"]] = block["name"]
    _require(bool(pending) == (row["stopReason"] == "toolUse"))
    return not pending and any(block["text"].strip() for block in content)


def validate_snapshot(state):
    _require(_fields(state, {"format", "entries"}) and state["format"] == FORMAT
             and isinstance(state["entries"], list) and len(state["entries"]) > 1)
    if len(state["entries"]) > MAX_ENTRIES:
        raise OverflowError("OpenClaw checkpoint entry limit exceeded.")
    encoded = json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_STATE_BYTES:
        raise OverflowError("OpenClaw checkpoint byte limit exceeded.")
    header, *entries = state["entries"]
    _require(_fields(header, {"type", "version", "id", "timestamp", "cwd"}) and header["type"] == "session"
             and type(header["version"]) is int and header["version"] == 4
             and header["cwd"] == "/workspace" and _matches(SESSION_ID, header["id"])
             and _timestamp(header["timestamp"]))
    parent, ids, pending, completed = None, set(), {}, False
    for entry in entries:
        _require(isinstance(entry, dict) and _matches(ENTRY_ID, entry.get("id"))
                 and entry["id"] not in ids and _timestamp(entry.get("timestamp")))
        kind = entry.get("type")
        if kind == "message":
            _require(_fields(entry, ENTRY_FIELDS | {"message"}))
            completed = _message(entry["message"], pending)
        elif kind == "model_change":
            _require(_fields(entry, ENTRY_FIELDS | {"provider", "modelId"})
                     and (entry["provider"], entry["modelId"]) == ("local", "demo-model"))
        elif kind == "thinking_level_change":
            _require(_fields(entry, ENTRY_FIELDS | {"thinkingLevel"}) and entry["thinkingLevel"] == "off")
        else:
            _require(kind == "compaction" and _fields(entry, ENTRY_FIELDS | {"summary", "firstKeptEntryId", "tokensBefore"})
                     and isinstance(entry["summary"], str) and isinstance(entry["firstKeptEntryId"], str)
                     and entry["firstKeptEntryId"] in ids and _nonnegative_int(entry["tokensBefore"]) and not pending)
        _require(entry["parentId"] == parent)
        parent = entry["id"]
        ids.add(parent)
    _require(completed and not pending)
