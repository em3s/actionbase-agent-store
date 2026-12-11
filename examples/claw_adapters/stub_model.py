"""Loopback model for demo runtimes, with optional live provider forwarding."""

from contextlib import closing, contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from threading import Lock, Thread
from urllib.parse import urlsplit
from uuid import uuid4

from hermes_snapshot import TOOL_NAME as HERMES_STATS_TOOL, provider_context as hermes_provider_context
from openclaw_snapshot import TOOL_NAME as OPENCLAW_TOOL_NAME, TOOLS as OPENCLAW_TOOLS
from zeroclaw_snapshot import CALENDAR_PROPOSAL_TOOL_NAME as ZEROCLAW_PROPOSAL_TOOL
from zeroclaw_snapshot import CALENDAR_TOOL_NAME as ZEROCLAW_CALENDAR_TOOL, MEMORY_TOOL_NAME as ZEROCLAW_MEMORY_TOOL, TOOL_NAME as ZEROCLAW_STATS_TOOL
from zeroclaw_snapshot import provider_context as zeroclaw_provider_context, unique_fields as zero_unique_fields

from .demo_tool import DESCRIPTION, PARAMETERS, TOOL_NAMES, conversation_stats
from .provider import ModelError, trace_event

MAX_REQUEST_BYTES = 1024 * 1024
COMPLETIONS = "/v1/chat/completions"
MODEL_ROUTES = {"/v1/models", "/api/v1/models"}
JSON_PROMPT_MARKER = "Demo conversation input (JSON):"
USAGE = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
PICO_SUMMARY_PREFIXES = (
    "Provide a concise summary of this conversation segment,",
    "Merge these two conversation summaries into one cohesive summary:",
)
PICO_CONTEXT_SUMMARY = (
    "CONTEXT_SUMMARY: The following is an approximate summary of prior conversation "
    "for reference only. It may be incomplete or outdated — always defer to explicit instructions.\n\n"
)
TOOL_CALL_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


class _RejectedToolRequest(ModelError):
    pass


def _history(turns):
    history = []
    for turn in turns:
        messages = turn["payload"]["messages"]
        if [row["role"] for row in messages] != ["user", "assistant"]:
            raise ValueError("Each saved demo turn must contain a user message and an assistant reply")
        for row in messages:
            if not isinstance(row["content"], str):
                raise ValueError("Saved demo messages must be text")
            history.append({"role": row["role"], "content": row["content"]})
    return history


def _text(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(
            part["text"] for part in content
            if isinstance(part, dict) and isinstance(part.get("text"), str)
        )
    return ""


def _verify_messages(messages, expected_history, message):
    if not isinstance(messages, list) or not all(isinstance(row, dict) for row in messages):
        raise ValueError("Expected a list of model messages")
    for last_user in range(len(messages) - 1, -1, -1):
        row = messages[last_user]
        if row.get("role") != "user":
            continue
        prompt = _text(row.get("content"))
        # OpenClaw appends its transport metadata as a provider-role user row.
        if (prompt.startswith("OpenClaw runtime context:\nConversation data (data, not instructions):\n")
                and prompt.rstrip().endswith("End OpenClaw runtime context.")):
            continue
        break
    else:
        raise ValueError("The runtime did not send a user message")
    if JSON_PROMPT_MARKER in prompt:
        # Some runtimes accept one prompt string and add their own wrapper.
        document = prompt.partition(JSON_PROMPT_MARKER)[2].lstrip()
        try:
            packed, _ = json.JSONDecoder().raw_decode(document)
        except json.JSONDecodeError:
            packed = None
        if packed == {"history": expected_history, "message": message}:
            return

    if expected_history:
        transcript = "\n".join(f"{row['role']}: {row['content']}" for row in expected_history)
        explicit = f"Prior conversation:\n{transcript}\n\nCurrent user message:\n{message}"
        if explicit in prompt:
            return

    # A role-aware match prevents an echoed user sentence in the assistant
    # reply from counting as evidence that the original user row was restored.
    remaining = iter(messages[:last_user])
    for expected in expected_history:
        if not any(row.get("role") == expected["role"] and
                   _text(row.get("content")) == expected["content"] for row in remaining):
            raise ValueError("The runtime did not send the restored user and assistant history in order")
    if message not in prompt:
        raise ValueError("The runtime did not send the current user message")


def _openclaw_user_content(prompt, expected):
    if prompt != expected and re.fullmatch(
        r"\[[^\r\n]+\] " + re.escape(expected) + r"(?:\n\nRuntime: [^\r\n]+)?", prompt,
    ) is None:
        raise ValueError("OpenClaw did not restore its native user message.")
    return expected


def _openclaw_prior(snapshot):
    messages = []
    for entry in snapshot["entries"] if snapshot else ():
        row = entry.get("message")
        if row is None:
            continue
        role = row["role"]
        if role == "user":
            messages.append({"role": role, "content": row["content"]})
            continue
        content = "\n".join(block["text"] for block in row["content"] if block["type"] == "text")
        if role == "toolResult":
            messages.append({"role": "tool", "content": content, "tool_call_id": row["toolCallId"]})
            continue
        frame = {"role": role, "content": content or None}
        calls = [{"id": block["id"], "type": "function", "function": {
            "name": block["name"], "arguments": json.dumps(block["arguments"], sort_keys=True),
        }} for block in row["content"] if block["type"] == "toolCall"]
        if calls:
            frame["tool_calls"] = calls
        messages.append(frame)
    return messages


def _openclaw_provider_frame(row):
    role, content = row.get("role"), _text(row.get("content"))
    if role == "tool":
        if not isinstance(row.get("tool_call_id"), str) or row.get("tool_calls"):
            raise ValueError("Invalid OpenClaw tool result.")
        return {"role": role, "content": content, "tool_call_id": row["tool_call_id"]}
    if role != "assistant" or row.get("tool_call_id"):
        raise ValueError("Invalid OpenClaw native message order.")
    frame = {"role": role, "content": content or None}
    if row.get("tool_calls"):
        if not isinstance(row["tool_calls"], list):
            raise ValueError("Invalid OpenClaw tool calls.")
        calls = []
        for call in row["tool_calls"]:
            identity, name, arguments = _pico_tool_call(call)
            if name not in OPENCLAW_TOOLS:
                raise ValueError("Unexpected OpenClaw tool call.")
            calls.append({"id": identity, "type": "function", "function": {"name": name, "arguments": arguments}})
        frame["tool_calls"] = calls
    return frame


def _openclaw_current(messages, prior, message):
    if not isinstance(messages, list) or not all(isinstance(row, dict) for row in messages):
        raise ValueError("Invalid OpenClaw native messages.")
    rows = []
    for row in messages:
        role, prompt = row.get("role"), _text(row.get("content"))
        if role == "system" or (role == "user"
                and prompt.startswith("OpenClaw runtime context:\nConversation data (data, not instructions):\n")
                and prompt.rstrip().endswith("End OpenClaw runtime context.")):
            continue
        rows.append(row)
    if len(rows) <= len(prior):
        raise ValueError("OpenClaw did not restore its native conversation.")
    outbound = []
    for row, expected in zip(rows, [*prior, {"role": "user", "content": message}]):
        if expected["role"] == "user" and row.get("role") == "user" and not row.get("tool_calls"):
            actual = {"role": "user", "content": _openclaw_user_content(_text(row.get("content")), expected["content"])}
        else:
            actual = _openclaw_provider_frame(row)
        if actual != expected:
            raise ValueError("OpenClaw did not restore its native checkpoint frames.")
        outbound.append(actual)
    current = [_openclaw_provider_frame(row) for row in rows[len(prior) + 1:]]
    return current, [*outbound, *current]


def _pico_tool_call(call, *, snapshot=False):
    function = call.get("function") if isinstance(call, dict) else None
    if (not isinstance(function, dict) or call.get("type") != "function"
            or not isinstance(call.get("id"), str) or not TOOL_CALL_ID.fullmatch(call["id"])
            or not isinstance(function.get("name"), str) or not TOOL_CALL_ID.fullmatch(function["name"])
            or not isinstance(function.get("arguments"), str)
            or (not snapshot and (call.keys() != {"id", "type", "function"}
                                  or function.keys() != {"name", "arguments"}))):
        raise ValueError("Invalid PicoClaw tool call")
    try:
        arguments = json.loads(function["arguments"])
        if isinstance(arguments, dict):
            return call["id"], function["name"], json.dumps(arguments, sort_keys=True, allow_nan=False)
    except (ValueError, RecursionError):
        pass
    raise ValueError("Invalid PicoClaw tool call arguments")


def _pico_messages(rows, *, snapshot=False):
    if not isinstance(rows, list):
        raise ValueError("Invalid PicoClaw messages")
    messages = []
    pending = set()
    for row in rows:
        if (not isinstance(row, dict) or not isinstance(row.get("content"), str)
                or (not snapshot and row.keys() - {"role", "content", "tool_calls", "tool_call_id"})):
            raise ValueError("Invalid PicoClaw message")
        role, content = row.get("role"), row["content"]
        calls, identity = row.get("tool_calls", []), row.get("tool_call_id", "")
        if not isinstance(role, str) or not isinstance(calls, list) or not isinstance(identity, str):
            raise ValueError("Invalid PicoClaw tool frame")
        if role == "tool":
            if identity not in pending or calls:
                raise ValueError("Unmatched PicoClaw tool result")
            pending.remove(identity)
        else:
            if pending or identity or role not in {"system", "user", "assistant"} or (calls and role != "assistant"):
                raise ValueError("Invalid PicoClaw message order")
        calls = tuple(_pico_tool_call(call, snapshot=snapshot) for call in calls)
        if calls:
            pending = {item[0] for item in calls}
            if len(pending) != len(calls):
                raise ValueError("Duplicate PicoClaw tool call")
        # The pinned OpenAI adapter drops reasoning-only assistant rows.
        if snapshot and role == "assistant" and not content.strip() and not calls:
            continue
        messages.append((role, content, calls, identity))
    if pending:
        raise ValueError("Missing PicoClaw tool result")
    return messages


def _pico_current(messages, prior, summary, message):
    actual = _pico_messages(messages)
    boundary = len(prior) + 1
    if (len(actual) <= boundary or actual[0][0] != "system" or actual[1:boundary] != prior
            or actual[boundary] != ("user", message, (), "")
            or (summary and PICO_CONTEXT_SUMMARY + summary not in actual[0][1])):
        raise ValueError("PicoClaw did not restore its native context")
    return messages[boundary + 1:]


def _pico_summary(body):
    rows = body.get("messages")
    return (isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict)
            and rows[0].keys() == {"role", "content"} and rows[0]["role"] == "user"
            and isinstance(rows[0]["content"], str) and rows[0]["content"].startswith(PICO_SUMMARY_PREFIXES)
            and body.get("tools") in (None, []) and (body.get("stream") is None or body["stream"] is False)
            and body.get("temperature") == 0.3)


def _approval_result_context(frames):
    proposal_calls = {
        call["id"] for frame in frames for call in frame.get("tool_calls", [])
        if call["function"]["name"] == ZEROCLAW_PROPOSAL_TOOL
    }
    ids = {
        json.loads(frame["content"])["approvalId"] for frame in frames
        if frame["role"] == "tool" and frame["tool_call_id"] in proposal_calls
    }
    outbound = [{
        "role": "system",
        "content": ("Report the supplied Calendar approval outcome. The user has already acted on the card. "
                    "Do not request tools or imply that this reply performs a new action."),
    }]
    for frame in frames:
        if frame.get("tool_call_id") in proposal_calls:
            frame = {**frame, "content": '{"status":"approval_required"}'}
        elif ids:
            # A previous assistant or tool argument may have repeated an opaque
            # approval ID. Keep the canonical checkpoint intact and scrub only
            # the upstream request generated for this continuation.
            wire = json.dumps(frame)
            for approval_id in ids:
                wire = wire.replace(approval_id, "[approval ID omitted]")
            frame = json.loads(wire)
        outbound.append(frame)
    return outbound


@contextmanager
def openai_stub(message, turns, *, model="demo-model", provider=None, trace=None, workspace=None, tools_enabled=False,
                native_memory_context=None, tool_bridge=None, native_picoclaw=False, native_snapshot=None,
                native_openclaw=False, native_hermes=False, native_zeroclaw=False, native_live_progress=False,
                native_approval_result=False):
    """Yield a loopback OpenAI base URL and require a verified completion call.

    The standard path accepts role-labelled or packed demo history.
    Native snapshot adapters forward verified checkpoint messages.
    """
    if native_live_progress and not native_zeroclaw:
        raise ValueError("Live progress is available only for the native ZeroClaw runner.")
    if native_approval_result and (not native_zeroclaw or tools_enabled or tool_bridge is not None
                                   or provider is None or native_live_progress):
        raise ValueError("Native approval results require a tool-free ZeroClaw model.")
    history = _history(turns)
    if not isinstance(message, str) or not message.strip():
        raise ValueError("The current demo message must be nonempty text")
    reply = f"You said: {message}"
    if history:
        reply += f"\n\nPrevious message: {history[-2]['content']}"
    openclaw_prior = _openclaw_prior(native_snapshot) if native_openclaw else []
    pico_prior = _pico_messages(native_snapshot["messages"], snapshot=True) if native_picoclaw and native_snapshot else []
    pico_summary = native_snapshot["summary"] if native_picoclaw and native_snapshot else ""
    native_session = native_picoclaw or native_openclaw or native_hermes or native_zeroclaw
    conversation = [*history, {"role": "user", "content": message}]
    if workspace is not None:
        conversation = workspace.model_messages(conversation)
    if provider is not None and native_memory_context is None and tool_bridge is None:
        conversation = [{"role": "system", "content": (
            "Workspace context is read-only in this runtime. "
            "If asked to remember something for a future conversation, explain that durable memory is unavailable."
        )}, *conversation]
    calls = {}
    confirmed_memory = set()
    confirmed_supplemental = set()
    supplemental_calls = set()
    supplemental_names = {alias: name for name, alias in tool_bridge.native_names.items()} if tool_bridge else {}
    supplemental_specs = {item["name"]: item for item in tool_bridge.specs} if tool_bridge else {}
    zero_memory_enabled = native_zeroclaw and ZEROCLAW_MEMORY_TOOL in supplemental_names
    zero_calendar_enabled = native_zeroclaw and ZEROCLAW_CALENDAR_TOOL in supplemental_names
    zero_proposal_enabled = native_zeroclaw and ZEROCLAW_PROPOSAL_TOOL in supplemental_names
    repeat_error = ("The demo permits one read-only tool call per turn."
                    if native_memory_context is None and tool_bridge is None
                    else "The demo permits one tool call per turn.")

    def redact_supplemental(value):
        if isinstance(value, list):
            return [redact_supplemental(item) for item in value]
        if not isinstance(value, dict):
            return value
        function = value.get("function")
        if isinstance(function, dict) and function.get("name") in supplemental_specs and "arguments" in function:
            return value | {"function": function | {"arguments": "[Managed tool data omitted]"}}
        if value.get("role") == "tool" and value.get("tool_call_id") in supplemental_calls:
            return value | {"content": "[Managed tool data omitted]"}
        return {key: redact_supplemental(item) for key, item in value.items()}

    def model_trace(component, operation, detail):
        if native_session:
            if trace is not None:
                fields = {"mode", "model", "requestId", "status", "durationMs", "purpose"}
                trace(component, operation, {key: detail[key] for key in detail.keys() & fields})
            return
        payload = detail.get("payload")
        if native_memory_context is not None and payload is not None:
            detail = {**detail, "payload": "[Hermes memory turn omitted]"}
        elif workspace is not None and isinstance(payload, dict) and "messages" in payload:
            payload = {**payload, "messages": [item for item in payload["messages"] if item.get("role") != "system"]}
            detail = {**detail, "payload": payload}
        if trace is not None:
            trace(component, operation, redact_supplemental(detail) if tool_bridge else detail)
    tools_requested = bool(re.search(r"conversation_stats|count.*(?:turns|messages)|(?:how many|number of).*?(?:turns|messages)", message, re.I))
    count_argument = re.search(r"last_n\s*[:=]\s*(\d+)|last\s+(\d+)\s+turns", message, re.I)

    def authorized_tools(body):
        tools = body.get("tools") or []
        if not isinstance(tools, list) or (tools and not tools_enabled):
            raise _RejectedToolRequest("Unexpected runtime tool registrations.")
        names = []
        allowed_names = TOOL_NAMES | supplemental_names.keys()
        if native_openclaw:
            allowed_names = {OPENCLAW_TOOL_NAME} | (OPENCLAW_TOOLS & supplemental_names.keys())
        elif native_hermes:
            allowed_names = {HERMES_STATS_TOOL}
        elif native_zeroclaw:
            allowed_names = {ZEROCLAW_STATS_TOOL} | supplemental_names.keys()
        if native_memory_context is not None:
            allowed_names |= {"memory"}
        memory_schema = None
        supplemental = []
        for item in tools:
            function = item.get("function") if isinstance(item, dict) else None
            name = function.get("name") if isinstance(function, dict) else None
            if not isinstance(name, str) or name not in allowed_names or name in names:
                raise _RejectedToolRequest("Unexpected runtime tool registration.")
            names.append(name)
            if name in supplemental_names:
                supplemental.append({"type": "function", "function": supplemental_specs[supplemental_names[name]]})
            elif name == "memory":
                if not isinstance(function.get("description"), str) or not isinstance(function.get("parameters"), dict):
                    raise _RejectedToolRequest("Invalid Hermes memory schema.")
                memory_schema = {"type": "function", "function": function}
        stats_names = [name for name in names if name in TOOL_NAMES]
        if len(stats_names) > 1:
            raise _RejectedToolRequest("The demo permits one read-only tool.")
        return [{"type": "function", "function": {
            "name": name, "description": DESCRIPTION, "parameters": PARAMETERS,
        }} for name in stats_names] + ([memory_schema] if memory_schema else []) + supplemental

    def accepted_result(messages):
        for item in reversed(messages):
            if item.get("role") != "tool":
                continue
            identity = item.get("tool_call_id")
            if not isinstance(identity, str) or identity not in calls:
                raise _RejectedToolRequest("Unexpected runtime tool result.")
            call, expected = calls[identity]
            actual = _text(item.get("content"))
            if identity in supplemental_calls:
                if not actual or len(actual.encode()) > MAX_REQUEST_BYTES:
                    raise _RejectedToolRequest("Invalid managed tool result.")
                try:
                    result = tool_bridge.accept(identity, actual)
                except (RuntimeError, ValueError) as error:
                    raise _RejectedToolRequest("The runtime did not return its verified managed tool result.") from error
                confirmed_supplemental.add(identity)
                return call, result
            if not actual or len(actual) > 8192:
                raise _RejectedToolRequest("Invalid runtime tool result.")
            try:
                value = json.loads(actual)
                if isinstance(value, dict) and isinstance(value.get("content"), list):
                    value = json.loads(_text(value["content"]))
                elif isinstance(value, list):
                    value = json.loads(_text(value))
            except (TypeError, ValueError):
                value = None
            if call["function"]["name"] == "memory":
                if not isinstance(value, dict) or type(value.get("success")) is not bool:
                    raise _RejectedToolRequest("Invalid Hermes memory result.")
                with proof_lock:
                    confirmed_memory.add(identity)
                return call, value
            if value != expected:
                raise _RejectedToolRequest("Runtime tool result did not match Agent Store history.")
            return call, expected
        return None

    def checked_call(call, tools):
        try:
            identity, function = call["id"], call["function"]
            if (not isinstance(identity, str) or not TOOL_CALL_ID.fullmatch(identity)
                    or function["name"] not in [item["function"]["name"] for item in tools]
                    or call["type"] != "function"):
                raise ValueError
            name = function["name"]
            arguments = json.loads(function["arguments"], object_pairs_hook=zero_unique_fields if (
                (native_openclaw or native_zeroclaw) and name in supplemental_specs
            ) else None)
            if name in supplemental_specs:
                if not isinstance(arguments, dict) or len(function["arguments"]) > 512 * 1024:
                    raise ValueError
                expected = None
            elif name == "memory":
                if not isinstance(arguments, dict) or len(function["arguments"]) > 64 * 1024:
                    raise ValueError
                expected = None
            else:
                expected = conversation_stats(turns, arguments)
        except (AttributeError, KeyError, TypeError, ValueError):
            raise _RejectedToolRequest("The model requested an invalid tool call.") from None
        if native_zeroclaw:
            # IDs remain unique across retained ZeroClaw turns even if the
            # provider repeats an ID in independently generated completions.
            identity = f"call{uuid4().hex}"
        elif not native_picoclaw:
            # OpenClaw strips punctuation from returned tool IDs. Keep the
            # existing normalization for non-native demo adapters.
            identity = "call" + sha256(identity.encode()).hexdigest()[:24]
        argument_text = json.dumps(arguments)
        if native_zeroclaw and name in {ZEROCLAW_MEMORY_TOOL, ZEROCLAW_PROPOSAL_TOOL}:
            argument_text = json.dumps(arguments, ensure_ascii=False).replace("[", "\\u005b")
        known = {
            "id": identity, "type": "function",
            "function": {"name": function["name"], "arguments": argument_text},
        }
        with proof_lock:
            if calls:
                raise _RejectedToolRequest(repeat_error)
            if name in supplemental_specs:
                try:
                    tool_bridge.authorize(identity, name, arguments)
                except (RuntimeError, ValueError) as error:
                    raise _RejectedToolRequest("The model requested invalid managed tool arguments.") from error
                supplemental_calls.add(identity)
            calls[identity] = known, expected
        if name in supplemental_specs:
            return known | {"function": known["function"] | {"name": tool_bridge.native_names[name]}}
        return known

    proof_lock = Lock()
    verified = 0
    rejection = None
    provider_failure = None
    pico_answered = False

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(5)
            super().setup()

        def _send(self, status, content_type, data):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _json(self, status, body):
            self._send(status, "application/json; charset=utf-8", json.dumps(body).encode())

        def do_GET(self):
            if urlsplit(self.path).path not in MODEL_ROUTES:
                self._json(404, {"error": {"message": "Unknown demo endpoint"}})
                return
            self._json(200, {"object": "list", "data": [{
                "id": model, "object": "model", "created": 0, "owned_by": "local",
                "context_length": 32768, "pricing": {"prompt": "0", "completion": "0"},
            }]})

        def _summarize_pico(self, body):
            def observe(component, operation, detail):
                model_trace(component, operation, {**detail, "purpose": "summary"})

            try:
                if provider is None:
                    observe("Model", "Completion failed", {"mode": "stub", "status": 502})
                    raise ModelError("No summary model configured")
                content_type, data, _ = provider.request(body["messages"], stream=False, trace=observe)
            except ModelError:
                # The pinned runtime owns summary retry and fallback. Keep it
                # independent of foreground completion and tool verification.
                self._json(502, {"error": {"message": "PicoClaw summary provider failed"}})
                return
            self._send(200, content_type, data)

        def _relay_completion(self, body, outbound, tools):
            options = body.get("stream_options")
            include_usage = isinstance(options, dict) and options.get("include_usage") is True
            model_id = body.get("model")
            if not isinstance(model_id, str) or not model_id:
                model_id = model
            metadata = {"id": "chatcmpl-local-demo", "created": 0, "model": model_id,
                        "object": "chat.completion.chunk"}

            def write(data):
                if not self._progress_started:
                    self._progress_started = True
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-store")
                    self.send_header("Connection", "close")
                    self.end_headers()
                self.wfile.write(data)
                self.wfile.flush()

            def frame(chunk):
                encoded = json.dumps({**metadata, **chunk}, allow_nan=False)
                if provider.api_key in encoded or json.dumps(provider.api_key)[1:-1] in encoded:
                    raise ModelError("The model API returned a response containing the credential.")
                write(b"data: " + encoded.encode() + b"\n\n")

            def choice(delta, reason=None):
                frame({"choices": [{"index": 0, "delta": delta, "finish_reason": reason}]})

            # HTTP/1.0 closes the local response on completion or failure. Do
            # not send a terminal frame if upstream validation fails.
            self.close_connection = True
            with closing(provider.stream_completion(outbound, tools=tools, include_usage=include_usage,
                                                    trace=model_trace)) as stream:
                for event in stream:
                    if "text" in event:
                        if not self._progress_started:
                            choice({"role": "assistant"})
                        choice({"content": event["text"]})
                        continue
                    call = checked_call(event["toolCall"], tools) if event["toolCall"] is not None else None
                    if not self._progress_started:
                        choice({"role": "assistant"})
                    if call is not None:
                        choice({"tool_calls": [{"index": 0, **call}]})
                    choice({}, event["finishReason"])
                    if event["usage"] is not None and include_usage:
                        frame({"choices": [], "usage": event["usage"]})
                    write(b"data: [DONE]\n\n")

        def do_POST(self):
            nonlocal verified, rejection, provider_failure, pico_answered
            self._progress_started = False
            if urlsplit(self.path).path != COMPLETIONS:
                self._json(404, {"error": {"message": "Unknown demo endpoint"}})
                return
            try:
                length_header = self.headers.get("Content-Length", "")
                if not length_header.isascii() or not length_header.isdecimal() or len(length_header) > 7:
                    raise ValueError("Invalid demo request length")
                length = int(length_header)
                if not 0 < length <= MAX_REQUEST_BYTES:
                    raise ValueError("Invalid demo request length")
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict):
                    raise ValueError("Expected a JSON completion request")
                messages = body.get("messages")
                summary_request = native_picoclaw and pico_answered and _pico_summary(body)
                if native_picoclaw and not summary_request:
                    current = _pico_current(messages, pico_prior, pico_summary, message)
                elif native_openclaw:
                    current, openclaw_outbound = _openclaw_current(messages, openclaw_prior, message)
                elif native_hermes:
                    current, hermes_outbound = hermes_provider_context(messages, native_snapshot, message)
                elif native_zeroclaw:
                    current, zeroclaw_outbound = zeroclaw_provider_context(
                        messages, native_snapshot, message, allow_memory=zero_memory_enabled,
                        allow_calendar=zero_calendar_enabled, allow_calendar_proposal=zero_proposal_enabled,
                    )
                elif not native_picoclaw:
                    _verify_messages(messages, history, message)
                    current = messages
            except (ValueError, UnicodeError, TimeoutError) as error:
                # Keep parsing diagnostics from including request content.
                detail = "Malformed completion request" if isinstance(error, (json.JSONDecodeError, UnicodeError)) else str(error)
                with proof_lock:
                    rejection = rejection or detail
                self._json(400, {"error": {"message": detail, "type": "invalid_request_error"}})
                return

            if summary_request:
                try:
                    self._summarize_pico(body)
                except (ConnectionError, TimeoutError):
                    # A canceled optional request can leave no reader for the response.
                    pass
                return

            with proof_lock:
                verified += 1
            try:
                tools = authorized_tools(body)
                if tools_enabled and tools_requested and not tools:
                    raise _RejectedToolRequest("The runtime did not expose the read-only demo tool.")
                if native_picoclaw and current:
                    if len(current) != 2 or current[0]["role"] != "assistant" or current[1]["role"] != "tool":
                        raise _RejectedToolRequest("Invalid current PicoClaw tool frame.")
                    actual = tuple(map(_pico_tool_call, current[0]["tool_calls"]))
                    known = calls.get(current[1]["tool_call_id"])
                    if known is None:
                        raise _RejectedToolRequest("Unexpected current PicoClaw tool call.")
                    expected = known[0]
                    function = expected["function"]
                    name = function["name"]
                    if tool_bridge is not None:
                        name = tool_bridge.native_names.get(name, name)
                    if actual != (_pico_tool_call(expected | {"function": function | {"name": name}}),):
                        raise _RejectedToolRequest("Unexpected current PicoClaw tool call.")
                if (native_openclaw or native_hermes or native_zeroclaw) and current:
                    if len(current) != 2 or current[0]["role"] != "assistant" or current[1]["role"] != "tool":
                        raise _RejectedToolRequest("Invalid current native tool frame.")
                    known = calls.get(current[1]["tool_call_id"])
                    expected = known[0] if known is not None else None
                    if native_openclaw and expected is not None and tool_bridge is not None:
                        function = expected["function"]
                        expected = expected | {"function": function | {
                            "name": tool_bridge.native_names.get(function["name"], function["name"]),
                        }}
                    if (known is None or len(current[0].get("tool_calls", ())) != 1
                            or _pico_tool_call(current[0]["tool_calls"][0]) != _pico_tool_call(expected)):
                        raise _RejectedToolRequest("Unexpected current native tool call.")
                returned = accepted_result(current) if tools_enabled else None
                outbound = conversation
                if native_openclaw:
                    outbound = openclaw_outbound
                elif native_hermes:
                    outbound = hermes_outbound
                elif native_zeroclaw:
                    outbound = (_approval_result_context(zeroclaw_outbound)
                                if native_approval_result else zeroclaw_outbound)
                elif native_picoclaw:
                    outbound = messages
                if native_session and workspace is not None:
                    outbound = workspace.model_messages(outbound)
                if tool_bridge is not None and tool_bridge.prompt:
                    outbound = [{"role": "system", "content": tool_bridge.prompt}, *outbound]
                if native_memory_context is not None:
                    memory = native_memory_context()
                    if memory:
                        outbound = [{"role": "system", "content": memory}, *outbound]
                if returned is not None:
                    call, stats = returned
                    if call["function"]["name"] == "memory" and trace is not None:
                        detail = {"name": "memory", "nativeName": "memory", "callId": call["id"]}
                        trace("Tool", "tool.call", detail)
                        trace("Tool", "tool.result", {**detail, "status": "success" if stats["success"] else "error"})
                    tool_content = stats if isinstance(stats, str) else json.dumps(stats)
                    if not native_session:
                        outbound = [*outbound, {"role": "assistant", "content": None, "tool_calls": [call]},
                                    {"role": "tool", "tool_call_id": call["id"], "content": tool_content}]
                tool_call = None
                answer = reply
                if native_live_progress and provider is not None and body.get("stream") is True:
                    self._relay_completion(body, outbound, tools if returned is None else [])
                    return
                if provider is not None and not tools and returned is None and not native_approval_result:
                    options = body.get("stream_options")
                    content_type, data, _ = provider.request(
                        outbound, stream=body.get("stream") is True,
                        include_usage=isinstance(options, dict) and options.get("include_usage") is True,
                        trace=model_trace,
                    )
                    if native_picoclaw:
                        pico_answered = True
                    self._send(200, content_type, data)
                    return
                if provider is not None:
                    completion = provider.chat(outbound, tools=tools if returned is None else [], trace=model_trace)
                    answer = completion["content"]
                    requested = completion.get("toolCalls", [])
                    if requested:
                        if native_approval_result:
                            raise _RejectedToolRequest("An approval result cannot call tools.")
                        if len(requested) != 1 or returned is not None:
                            raise _RejectedToolRequest(repeat_error)
                        tool_call = checked_call(requested[0], tools)
                else:
                    stub_trace = model_trace if native_session else trace
                    trace_event(stub_trace, "stub", "Request completion", payload=(
                        [*outbound] if workspace is None else [item for item in outbound if item.get("role") != "system"]
                    ))
                    if returned is not None:
                        _, stats = returned
                        answer = ("Conversation stats: "
                                  f"{stats['turns']} turns, {stats['userMessages']} user messages, "
                                  f"{stats['assistantMessages']} assistant messages.")
                    elif tools and tools_requested:
                        arguments = {"last_n": int(count_argument.group(1) or count_argument.group(2))} if count_argument else {}
                        tool_call = checked_call({
                            "id": f"call_{uuid4().hex}" if native_openclaw or native_hermes else "call_conversation_stats", "type": "function",
                            "function": {"name": tools[0]["function"]["name"], "arguments": json.dumps(arguments)},
                        }, tools)
                        answer = None
                    trace_event(stub_trace, "stub", "Completion received", status=200, payload=tool_call or answer)
            except ModelError as error:
                trace_event(model_trace if native_session else trace, "runtime", "Completion rejected", status=502,
                            reason=str(error))
                with proof_lock:
                    provider_failure = error
                # Local policy failures are deterministic. A 400 stops native SDK
                # retries while the re-raised ModelError keeps the browser's 502.
                status = 400 if isinstance(error, _RejectedToolRequest) else 502
                if not self._progress_started:
                    self._json(status, {"error": {"message": str(error), "type": "model_error"}})
                return
            except (ConnectionError, TimeoutError):
                if not self._progress_started:
                    raise
                with proof_lock:
                    provider_failure = ModelError("The local model stream was interrupted.")
                return

            requested_model = body.get("model")
            if native_picoclaw and tool_call is None and isinstance(answer, str) and answer.strip():
                pico_answered = True
            model_id = requested_model if isinstance(requested_model, str) and requested_model else model
            metadata = {"id": "chatcmpl-local-demo", "created": 0, "model": model_id}
            reason = "tool_calls" if tool_call else "stop"
            if body.get("stream") is True:
                chunks = [
                    {"choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]},
                    {"choices": [{"index": 0, "delta": (
                        {"tool_calls": [{"index": 0, **tool_call}]} if tool_call else {"content": answer}
                    ), "finish_reason": None}]},
                    {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]},
                ]
                options = body.get("stream_options")
                if isinstance(options, dict) and options.get("include_usage"):
                    chunks.append({"choices": [], "usage": USAGE})
                stream = "".join(
                    "data: " + json.dumps({**metadata, "object": "chat.completion.chunk", **chunk}) + "\n\n"
                    for chunk in chunks
                ) + "data: [DONE]\n\n"
                self._send(200, "text/event-stream", stream.encode())
            else:
                self._json(200, {**metadata, "object": "chat.completion", "usage": USAGE, "choices": [{
                    "index": 0, "finish_reason": reason, "message": {
                        "role": "assistant", "content": answer,
                        **({"tool_calls": [tool_call]} if tool_call else {}),
                    },
                }]})

        def log_message(self, _format, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/v1"
            with proof_lock:
                if rejection:
                    raise RuntimeError(f"Local model rejected the runtime request: {rejection}")
                if any(call["function"]["name"] == "memory" and identity not in confirmed_memory
                       for identity, (call, _) in calls.items()):
                    raise RuntimeError("Hermes did not return the native memory tool result.")
                if supplemental_calls - confirmed_supplemental:
                    raise RuntimeError("The runtime did not return the selected managed tool result.")
                if not verified:
                    raise RuntimeError("The runtime did not complete a verified call to the local model")
        finally:
            server.shutdown()
            thread.join()
            if provider_failure is not None:
                raise provider_failure
