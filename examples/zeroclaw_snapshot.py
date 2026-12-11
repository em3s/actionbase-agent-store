"""Validate the portable, text-only subset of ZeroClaw 0.9.0 native v2 history."""

from datetime import date, datetime
import json
import re


FORMAT = "zeroclaw-0.9.0-snapshot-v1"
MEMORY_FORMAT = "zeroclaw-0.9.0-memory-snapshot-v1"
CALENDAR_FORMAT = "zeroclaw-0.9.0-calendar-snapshot-v1"
CALENDAR_APPROVAL_FORMAT = "zeroclaw-0.9.0-calendar-approval-snapshot-v1"
MAX_STATE_BYTES = 128 * 1024
MAX_HISTORY = 256
TOOL_NAME = "demo__conversation_stats"
MEMORY_TOOL_NAME = "agent_store__memory_get"
CALENDAR_TOOL_NAME = "app__calendar_list"
CALENDAR_PROPOSAL_TOOL_NAME = "app__calendar_propose"
_CALL_ID = re.compile(r"[A-Za-z0-9_:-]{1,128}")
_APPROVAL_ID = re.compile(r"[0-9a-f]{32}")
_MEDIA = re.compile(r"\[(?:IMAGE|FILE|VIDEO|AUDIO):", re.I)
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_TIMESTAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:(?:0[0-9]|1[0-7]):[0-5][0-9]|18:00))"
)


def unique_fields(fields):
    result = dict(fields)
    if len(result) != len(fields):
        raise ValueError("Duplicate ZeroClaw snapshot field.")
    return result


def _text(value):
    if not isinstance(value, str) or _MEDIA.search(value):
        raise ValueError("ZeroClaw snapshots require text-only messages.")
    value.encode("utf-8")
    return value


def _arguments(text):
    if not isinstance(text, str) or not 1 <= len(text) <= 128:
        raise ValueError("Invalid ZeroClaw tool arguments.")
    arguments = json.loads(text, object_pairs_hook=unique_fields)
    if not isinstance(arguments, dict) or arguments.keys() - {"last_n"}:
        raise ValueError("Invalid ZeroClaw tool arguments.")
    last_n = arguments.get("last_n", 20)
    if type(last_n) is not int or not 1 <= last_n <= 20:
        raise ValueError("Invalid ZeroClaw tool window.")
    return json.dumps(arguments, sort_keys=True)


def _memory_text(value, maximum):
    if not isinstance(value, str) or len(value.encode("utf-8")) > maximum:
        raise ValueError("Invalid ZeroClaw memory text.")
    return value


def memory_key(value):
    key = _memory_text(value, 256)
    if not key or key.startswith("p|"):
        raise ValueError("Invalid ZeroClaw memory key.")
    return key


def _calendar_date(value):
    if not isinstance(value, str) or not _DATE.fullmatch(value):
        raise ValueError("Invalid calendar date.")
    return date.fromisoformat(value)


def _calendar_time(value):
    if not isinstance(value, str):
        raise ValueError("Invalid calendar timestamp.")
    match = _TIMESTAMP.fullmatch(value)
    if match is None:
        raise ValueError("Invalid calendar timestamp.")
    base, fraction, offset = match.groups()
    # Keep exact nanosecond ordering independently of Python's microsecond datetime precision.
    local = datetime.fromisoformat(base + ("+00:00" if offset == "Z" else offset))
    seconds = local.toordinal() * 86_400 + local.hour * 3600 + local.minute * 60 + local.second
    return seconds - int(local.utcoffset().total_seconds()), int((fraction or "").ljust(9, "0"))


def calendar_arguments(value):
    if not isinstance(value, dict) or value.keys() != {"date_from", "date_to"}:
        raise ValueError("Invalid calendar date range.")
    start = _calendar_date(value["date_from"])
    end = _calendar_date(value["date_to"])
    if not 0 <= (end - start).days <= 30:
        raise ValueError("Calendar date range must span 1 to 31 days.")
    return value


def calendar_result(value, arguments):
    calendar_arguments(arguments)
    if (not isinstance(value, dict) or value.keys() != {"events"} or not isinstance(value["events"], list)
            or len(value["events"]) > 20):
        raise ValueError("Invalid calendar event list.")
    for event in value["events"]:
        if not isinstance(event, dict) or event.keys() != {"title", "start", "end"}:
            raise ValueError("Invalid calendar event.")
        _memory_text(event["title"], 256)
        start, end = event["start"], event["end"]
        parse = _calendar_date if isinstance(start, str) and _DATE.fullmatch(start) else _calendar_time
        if parse(end) < parse(start):
            raise ValueError("Calendar event ends before it starts.")
    return value


def calendar_proposal_arguments(value):
    if not isinstance(value, dict) or value.keys() != {"title", "start", "end"}:
        raise ValueError("Invalid calendar proposal.")
    if not _memory_text(value["title"], 256).strip():
        raise ValueError("Calendar proposal requires a title.")
    start_seconds, start_fraction = _calendar_time(value["start"])
    end_seconds, end_fraction = _calendar_time(value["end"])
    elapsed = (end_seconds - start_seconds) * 1_000_000_000 + end_fraction - start_fraction
    if not 0 < elapsed <= 86_400 * 1_000_000_000:
        raise ValueError("Calendar proposal must span more than zero and up to 24 hours.")
    return value


def calendar_proposal_result(value):
    if (not isinstance(value, dict) or value.keys() != {"status", "approvalId"}
            or value["status"] != "approval_required" or not isinstance(value["approvalId"], str)
            or not _APPROVAL_ID.fullmatch(value["approvalId"])):
        raise ValueError("Invalid calendar proposal approval result.")
    return value


def _tool_call(call, allowed):
    if (not isinstance(call, dict) or call.keys() != {"id", "name", "arguments"}
            or not isinstance(call["id"], str) or not _CALL_ID.fullmatch(call["id"])):
        raise ValueError("Unexpected ZeroClaw native tool.")
    name, raw = call["name"], call["arguments"]
    if name == TOOL_NAME:
        arguments = _arguments(raw)
    elif name == MEMORY_TOOL_NAME and name in allowed:
        _memory_text(raw, 2048)
        fields = json.loads(raw, object_pairs_hook=unique_fields)
        if not isinstance(fields, dict) or fields.keys() != {"key"}:
            raise ValueError("Invalid ZeroClaw memory arguments.")
        arguments = json.dumps({"key": memory_key(fields["key"])}, sort_keys=True)
    elif name == CALENDAR_TOOL_NAME and name in allowed:
        _memory_text(raw, 256)
        fields = calendar_arguments(json.loads(raw, object_pairs_hook=unique_fields))
        arguments = json.dumps(fields, sort_keys=True)
    elif name == CALENDAR_PROPOSAL_TOOL_NAME and name in allowed:
        _memory_text(raw, 2048)
        fields = calendar_proposal_arguments(json.loads(raw, object_pairs_hook=unique_fields))
        arguments = json.dumps(fields, sort_keys=True)
    else:
        raise ValueError("Unexpected ZeroClaw native tool.")
    return {"id": call["id"], "type": "function", "function": {"name": name, "arguments": arguments}}


def _assistant(content, allowed):
    try:
        value = json.loads(content, object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        try:
            relaxed = json.loads(content)
        except (ValueError, RecursionError):
            relaxed = None
        if isinstance(relaxed, dict) and "tool_calls" in relaxed:
            raise ValueError("Invalid ZeroClaw assistant tool frame.") from None
        return {"role": "assistant", "content": _text(content)}
    if not isinstance(value, dict) or "tool_calls" not in value:
        return {"role": "assistant", "content": _text(content)}
    if (value.keys() != {"content", "tool_calls"}
            or not isinstance(value["tool_calls"], list) or len(value["tool_calls"]) != 1):
        raise ValueError("Invalid ZeroClaw assistant tool frame.")
    return {"role": "assistant", "content": (_text(value["content"]) or None) if value["content"] is not None else None,
            "tool_calls": [_tool_call(value["tool_calls"][0], allowed)]}


def _tool_result(content, call):
    result = json.loads(content, object_pairs_hook=unique_fields)
    if (not isinstance(result, dict) or result.keys() not in ({"tool_call_id", "content"},
                                                             {"tool_call_id", "content", "attachments"})
            or result.get("attachments", []) != [] or result["tool_call_id"] != call["id"]):
        raise ValueError("Unexpected ZeroClaw tool result.")
    name = call["function"]["name"]
    if name == CALENDAR_PROPOSAL_TOOL_NAME:
        text = _memory_text(result["content"], 512)
        calendar_proposal_result(json.loads(text, object_pairs_hook=unique_fields))
        return {"role": "tool", "tool_call_id": call["id"], "content": text}
    if name == CALENDAR_TOOL_NAME:
        text = _memory_text(result["content"], MAX_STATE_BYTES)
        calendar_result(json.loads(text, object_pairs_hook=unique_fields), json.loads(call["function"]["arguments"]))
        return {"role": "tool", "tool_call_id": call["id"], "content": text}
    if name == MEMORY_TOOL_NAME:
        text = _memory_text(result["content"], MAX_STATE_BYTES)
        value = json.loads(text, object_pairs_hook=unique_fields)
        key = json.loads(call["function"]["arguments"])["key"]
        if not isinstance(value, dict) or value.get("key") != key:
            raise ValueError("Invalid ZeroClaw memory result key.")
        if value.keys() == {"key", "content", "category"}:
            _memory_text(value["content"], 16 * 1024)
            _memory_text(value["category"], 256)
        elif value.keys() != {"key", "missing"} or value["missing"] is not True:
            raise ValueError("Invalid ZeroClaw memory result.")
        return {"role": "tool", "tool_call_id": call["id"], "content": text}
    text = _text(result["content"])
    if len(text) > 256:
        raise ValueError("Invalid ZeroClaw statistics result.")
    stats = json.loads(text, object_pairs_hook=unique_fields)
    limit = json.loads(call["function"]["arguments"]).get("last_n", 20)
    if (not isinstance(stats, dict) or stats.keys() != {"turns", "userMessages", "assistantMessages"}
            or any(type(value) is not int or not 0 <= value <= 20 for value in stats.values())
            or stats["turns"] > limit):
        raise ValueError("Invalid ZeroClaw statistics result.")
    return {"role": "tool", "tool_call_id": call["id"], "content": text}


_FORMAT_TOOLS = {
    FORMAT: frozenset(),
    MEMORY_FORMAT: frozenset({MEMORY_TOOL_NAME}),
    CALENDAR_FORMAT: frozenset({MEMORY_TOOL_NAME, CALENDAR_TOOL_NAME}),
    CALENDAR_APPROVAL_FORMAT: frozenset({MEMORY_TOOL_NAME, CALENDAR_TOOL_NAME, CALENDAR_PROPOSAL_TOOL_NAME}),
}


def validate_snapshot(state):
    if (not isinstance(state, dict) or state.keys() != {"format", "version", "history", "history_has_trim_breadcrumb"}
            or not isinstance(state["format"], str) or state["format"] not in _FORMAT_TOOLS
            or type(state["version"]) is not int or state["version"] != 2
            or state["history_has_trim_breadcrumb"] is not False
            or not isinstance(state["history"], list) or not 2 <= len(state["history"]) <= MAX_HISTORY):
        raise ValueError("Invalid ZeroClaw native session snapshot.")
    if len(json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()) > MAX_STATE_BYTES:
        raise OverflowError("The ZeroClaw snapshot exceeds its size limit.")
    messages, ids = [], set()
    need, call = "user", None
    allowed = _FORMAT_TOOLS[state["format"]]
    for row in state["history"]:
        if not isinstance(row, dict) or row.keys() != {"role", "content"} or row["role"] != need:
            raise ValueError("Invalid ZeroClaw native message order.")
        opaque = allowed and (need == "assistant" or need == "tool" and call["function"]["name"] in allowed)
        content = _memory_text(row["content"], MAX_STATE_BYTES) if opaque else _text(row["content"])
        if need == "user":
            if not content.strip():
                raise ValueError("Empty ZeroClaw input.")
            frame, need = {"role": "user", "content": content}, "assistant"
        elif need == "tool":
            frame, need = _tool_result(content, call), "assistant"
        else:
            frame = _assistant(content, allowed)
            if frame.get("tool_calls"):
                if call is not None:
                    raise ValueError("Only one ZeroClaw tool call per turn is supported.")
                call = frame["tool_calls"][0]
                if call["id"] in ids:
                    raise ValueError("Duplicate ZeroClaw tool call ID.")
                ids.add(call["id"])
                need = "tool"
            else:
                if not content.strip():
                    raise ValueError("Empty ZeroClaw completion.")
                call, need = None, "user"
        messages.append(frame)
    if need != "user":
        raise ValueError("The ZeroClaw snapshot ends with an incomplete turn.")
    return messages


def _provider_frame(row, allowed):
    if not isinstance(row, dict):
        raise ValueError("Invalid ZeroClaw provider frame.")
    role, content = row.get("role"), row.get("content")
    if (role == "tool" and row.keys() - {"name"} == {"role", "content", "tool_call_id"}
            and isinstance(row.get("name", TOOL_NAME), str)
            and (row.get("name", TOOL_NAME) == TOOL_NAME or row["name"] in allowed)):
        return {"role": role, "content": _memory_text(content, MAX_STATE_BYTES) if allowed else _text(content),
                "tool_call_id": row["tool_call_id"]}
    if (role == "assistant" and row.keys() - {"content"} == {"role", "tool_calls"}
            and isinstance(row["tool_calls"], list) and len(row["tool_calls"]) == 1):
        call = row["tool_calls"][0]
        if (not isinstance(call, dict) or call.keys() != {"id", "type", "function"} or call["type"] != "function"
                or not isinstance(call["function"], dict) or call["function"].keys() != {"name", "arguments"}):
            raise ValueError("Invalid ZeroClaw provider call.")
        text = _text(content) or None if content is not None else None
        return {"role": role, "content": text,
                "tool_calls": [_tool_call({"id": call["id"], **call["function"]}, allowed)]}
    if role in {"user", "assistant"} and row.keys() == {"role", "content"}:
        return {"role": role, "content": _text(content)}
    raise ValueError("Invalid ZeroClaw provider frame.")


def provider_context(messages, prior, message, *, allow_memory=False, allow_calendar=False,
                     allow_calendar_proposal=False):
    if (not isinstance(messages, list) or not messages or not isinstance(messages[0], dict)
            or messages[0].get("role") != "system"):
        raise ValueError("ZeroClaw did not reconstruct its system frame.")
    restored = validate_snapshot(prior) if prior is not None else []
    expected = [*restored, {"role": "user", "content": message}]
    historical = _FORMAT_TOOLS[prior["format"]] if prior is not None else frozenset()
    current = {name for name, enabled in (
        (MEMORY_TOOL_NAME, allow_memory), (CALENDAR_TOOL_NAME, allow_calendar),
        (CALENDAR_PROPOSAL_TOOL_NAME, allow_calendar_proposal),
    ) if enabled}
    outbound = [
        _provider_frame(row, historical if index < len(restored) else current)
        for index, row in enumerate(messages[1:])
    ]
    if outbound[:len(expected)] != expected:
        raise ValueError("ZeroClaw did not restore its native checkpoint frames.")
    return outbound[len(expected):], outbound
