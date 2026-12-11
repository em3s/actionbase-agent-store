"""Loopback model for demo runtimes, with optional live provider forwarding."""

from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from threading import Lock, Thread
from urllib.parse import urlsplit

from .demo_tool import DESCRIPTION, PARAMETERS, TOOL_NAMES, conversation_stats
from .provider import ModelError, trace_event

MAX_REQUEST_BYTES = 1024 * 1024
COMPLETIONS = "/v1/chat/completions"
MODEL_ROUTES = {"/v1/models", "/api/v1/models"}
JSON_PROMPT_MARKER = "Demo conversation input (JSON):"
USAGE = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}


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


@contextmanager
def openai_stub(message, turns, *, model="demo-model", provider=None, trace=None, workspace=None, tools_enabled=False,
                native_memory_context=None, tool_bridge=None):
    """Yield a loopback OpenAI base URL and require a verified completion call.

    Accepts structured chat history, the demo JSON prompt, or a role-labelled
    transcript followed by the current user message.
    """
    history = _history(turns)
    if not isinstance(message, str) or not message.strip():
        raise ValueError("The current demo message must be nonempty text")
    reply = f"You said: {message}"
    if history:
        reply += f"\n\nPrevious message: {history[-2]['content']}"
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

    def accepted_result(body):
        for item in reversed(body["messages"]):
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
            if (not isinstance(identity, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", identity)
                    or function["name"] not in [item["function"]["name"] for item in tools]
                    or call["type"] != "function"):
                raise ValueError
            arguments = json.loads(function["arguments"])
            name = function["name"]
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
        # OpenClaw strips punctuation from returned tool IDs. Use one
        # alphanumeric ID on both sides while preserving the provider's uniqueness.
        identity = "call" + sha256(identity.encode()).hexdigest()[:24]
        known = {
            "id": identity, "type": "function",
            "function": {"name": function["name"], "arguments": json.dumps(arguments)},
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

        def do_POST(self):
            nonlocal verified, rejection, provider_failure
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
                _verify_messages(body.get("messages"), history, message)
            except (ValueError, UnicodeError, TimeoutError) as error:
                # Keep parsing diagnostics from including request content.
                detail = "Malformed completion request" if isinstance(error, (json.JSONDecodeError, UnicodeError)) else str(error)
                with proof_lock:
                    rejection = rejection or detail
                self._json(400, {"error": {"message": detail, "type": "invalid_request_error"}})
                return

            with proof_lock:
                verified += 1
            try:
                tools = authorized_tools(body)
                if tools_enabled and tools_requested and not tools:
                    raise _RejectedToolRequest("The runtime did not expose the read-only demo tool.")
                returned = accepted_result(body) if tools_enabled else None
                outbound = conversation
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
                    outbound = [*outbound, {"role": "assistant", "content": None, "tool_calls": [call]},
                                {"role": "tool", "tool_call_id": call["id"], "content": tool_content}]
                tool_call = None
                answer = reply
                if provider is not None and not tools and returned is None:
                    options = body.get("stream_options")
                    content_type, data, _ = provider.request(
                        outbound, stream=body.get("stream") is True,
                        include_usage=isinstance(options, dict) and options.get("include_usage") is True,
                        trace=model_trace,
                    )
                    self._send(200, content_type, data)
                    return
                if provider is not None:
                    completion = provider.chat(outbound, tools=tools if returned is None else [], trace=model_trace)
                    answer = completion["content"]
                    requested = completion.get("toolCalls", [])
                    if requested:
                        if len(requested) != 1 or returned is not None:
                            raise _RejectedToolRequest(repeat_error)
                        tool_call = checked_call(requested[0], tools)
                else:
                    trace_event(trace, "stub", "Request completion", payload=(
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
                            "id": "call_conversation_stats", "type": "function",
                            "function": {"name": tools[0]["function"]["name"], "arguments": json.dumps(arguments)},
                        }, tools)
                        answer = None
                    trace_event(trace, "stub", "Completion received", status=200, payload=tool_call or answer)
            except ModelError as error:
                trace_event(trace, "runtime", "Completion rejected", status=502, reason=str(error))
                with proof_lock:
                    provider_failure = error
                # Local policy failures are deterministic. A 400 stops native SDK
                # retries while the re-raised ModelError keeps the browser's 502.
                status = 400 if isinstance(error, _RejectedToolRequest) else 502
                self._json(status, {"error": {"message": str(error), "type": "model_error"}})
                return

            requested_model = body.get("model")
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
