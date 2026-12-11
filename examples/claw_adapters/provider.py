"""Send demo model requests to an OpenAI-compatible chat completions endpoint."""

from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
import os
from socket import SHUT_RDWR
from threading import Timer
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4


MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_EVENT_BYTES = 64 * 1024
STREAM_SECONDS = 30
STREAM_IDLE_SECONDS = 15
DEFAULT_API_BASE = "https://api.openai.com/v1"
DEFAULT_MODEL = "gpt-5.4-mini"
COMPLETIONS_PATH = "/chat/completions"


class ModelError(RuntimeError):
    """A live model request failed."""


class _NoRedirect(HTTPRedirectHandler):
    # Never forward the bearer credential to a redirect target.
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def trace_event(trace, mode, operation, **detail):
    if trace is not None:
        trace("Model", operation, {"mode": mode, **detail})


def _chat_completion(data):
    try:
        response = json.loads(data)
        choice = response["choices"][0]
        message = choice["message"]
        content = message.get("content")
        tool_calls = message.get("tool_calls") or []
        finish_reason = choice.get("finish_reason") or ("tool_calls" if tool_calls else "stop")
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        raise ModelError("The model API returned an invalid completion.") from None
    if content is not None and not isinstance(content, str):
        raise ModelError("The model API did not return a text completion.")
    if not isinstance(tool_calls, list) or not isinstance(finish_reason, str):
        raise ModelError("The model API returned an invalid completion.")
    if not tool_calls and not (content and content.strip()):
        raise ModelError("The model API did not return a text completion.")
    return {"content": content, "toolCalls": tool_calls, "finishReason": finish_reason,
            "model": response.get("model"), "usage": response.get("usage")}


def _parse_stream(data):
    try:
        chunks = []
        for line in data.splitlines():
            if not line.startswith(b"data:"):
                continue
            event = line[5:].strip()
            if event == b"[DONE]":
                break
            for choice in json.loads(event).get("choices", []):
                content = choice.get("delta", {}).get("content")
                if choice.get("index") == 0 and isinstance(content, str):
                    chunks.append(content)
        text = "".join(chunks)
    except (ValueError, UnicodeError, AttributeError, TypeError):
        raise ModelError("The model API returned an invalid completion.") from None
    if not text.strip():
        raise ModelError("The model API did not return a text completion.")
    return text


def _redact(value, secret):
    if isinstance(value, str):
        return value.replace(secret, "[redacted]")
    if isinstance(value, list):
        return [_redact(item, secret) for item in value]
    if isinstance(value, dict):
        return {_redact(key, secret): _redact(item, secret) for key, item in value.items()}
    return value


def _invalid_stream():
    return ModelError("The model API returned an invalid stream.")


def _unique_fields(fields):
    result = dict(fields)
    if len(result) != len(fields):
        raise _invalid_stream()
    return result


def _invalid_constant(_value):
    raise _invalid_stream()


def _sse_events(response):
    size = 0
    event = bytearray()
    while True:
        line = response.readline(MAX_EVENT_BYTES + 1)
        size += len(line)
        if size > MAX_RESPONSE_BYTES or len(line) > MAX_EVENT_BYTES:
            raise ModelError("The model API response exceeded the demo limit.")
        if not line.endswith(b"\n"):
            raise _invalid_stream()
        line = line.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            value = line[5:].removeprefix(b" ")
            if len(event) + len(value) + 1 > MAX_EVENT_BYTES:
                raise _invalid_stream()
            event.extend(value + b"\n")
        elif not line and event:
            if bytes(event).strip() == b"[DONE]":
                return
            try:
                frame = json.loads(event, object_pairs_hook=_unique_fields, parse_constant=_invalid_constant)
            except (UnicodeError, ValueError, RecursionError):
                raise _invalid_stream() from None
            if not isinstance(frame, dict):
                raise _invalid_stream()
            event.clear()
            yield frame
        elif line.startswith(b"event:") and line[6:].strip() != b"message":
            raise _invalid_stream()


class _SecretHoldback:
    def __init__(self, secret):
        self.secret = secret
        self.pending = ""

    def push(self, text):
        combined = self.pending + text
        if self.secret in combined:
            raise ModelError("The model API returned a response containing the credential.")
        # Hold any suffix that could still become the credential in a later delta.
        longest = min(len(combined), len(self.secret) - 1)
        length = next((size for size in range(longest, 0, -1)
                       if self.secret.startswith(combined[-size:])), 0)
        if length:
            self.pending = combined[-length:]
            return combined[:-length]
        self.pending = ""
        return combined


def _collect_tool(delta, tool):
    calls = delta.get("tool_calls")
    if not isinstance(calls, list) or len(calls) != 1:
        raise _invalid_stream()
    call = calls[0]
    if (not isinstance(call, dict) or call.keys() - {"index", "id", "type", "function"}
            or type(call.get("index")) is not int or call["index"] != 0
            or call.get("type", "function") != "function"):
        raise _invalid_stream()
    function = call.get("function", {})
    if not isinstance(function, dict) or function.keys() - {"name", "arguments"}:
        raise _invalid_stream()
    for field, source in (("id", call), ("name", function), ("arguments", function)):
        fragment = source.get(field)
        if fragment is None:
            continue
        if not isinstance(fragment, str):
            raise _invalid_stream()
        tool[field] += fragment
        if len(tool[field]) > (512 if field == "arguments" else 128):
            raise _invalid_stream()


def _stream_frames(response, secret, allow_tool):
    holdback = _SecretHoldback(secret)
    tool = None
    usage = None
    reason = None
    has_text = False
    for frame in _sse_events(response):
        choices = frame.get("choices")
        if choices == []:
            counts = frame.get("usage")
            fields = ("prompt_tokens", "completion_tokens", "total_tokens")
            if (reason is None or usage is not None or not isinstance(counts, dict)
                    or any(type(counts.get(field)) is not int or not 0 <= counts[field] <= 2**53 - 1 for field in fields)):
                raise _invalid_stream()
            usage = {field: counts[field] for field in fields}
            continue
        if not isinstance(choices, list) or len(choices) != 1 or reason is not None:
            raise _invalid_stream()
        choice = choices[0]
        if not isinstance(choice, dict) or type(choice.get("index")) is not int or choice["index"] != 0:
            raise _invalid_stream()
        delta = choice.get("delta")
        if (not isinstance(delta, dict) or delta.keys() - {"role", "content", "tool_calls", "refusal"}
                or delta.get("role", "assistant") != "assistant" or delta.get("refusal") is not None):
            raise _invalid_stream()
        text = delta.get("content")
        if text is not None:
            if not isinstance(text, str) or (text and tool is not None):
                raise _invalid_stream()
            has_text |= bool(text.strip())
            safe = holdback.push(text)
            if safe:
                yield {"text": safe}
        if "tool_calls" in delta:
            if not allow_tool:
                raise ModelError("The model API returned an unrequested tool call.")
            if tool is None:
                tool = {"id": "", "name": "", "arguments": ""}
            _collect_tool(delta, tool)
        reason = choice.get("finish_reason")
        if reason is not None and reason not in ("stop", "tool_calls", "length", "content_filter"):
            raise _invalid_stream()
    if reason is None or (reason == "tool_calls") != (tool is not None):
        raise _invalid_stream()
    if tool is not None:
        if not all(tool.values()) or any(secret in value for value in tool.values()):
            raise _invalid_stream()
        try:
            arguments = json.loads(tool["arguments"], object_pairs_hook=_unique_fields,
                                   parse_constant=_invalid_constant)
        except (ValueError, RecursionError):
            raise _invalid_stream() from None
        if not isinstance(arguments, dict) or secret in json.dumps(arguments, ensure_ascii=False):
            raise _invalid_stream()
        tool = {"id": tool["id"], "type": "function",
                "function": {"name": tool["name"], "arguments": tool["arguments"]}}
    elif not has_text:
        raise ModelError("The model API did not return a text completion.")
    if holdback.pending:
        yield {"text": holdback.pending}
    yield {"finishReason": reason, "toolCall": tool, "usage": usage}


def _stop_socket(sock):
    try:
        sock.shutdown(SHUT_RDWR)
    except OSError:
        pass


@dataclass(frozen=True)
class LiveProvider:
    api_key: str = field(repr=False)
    model: str
    api_base: str = DEFAULT_API_BASE

    @classmethod
    def from_environment(cls):
        key = os.environ.get("ACTIONBASE_DEMO_API_KEY", "").strip()
        model = os.environ.get("ACTIONBASE_DEMO_MODEL", "").strip()
        base = os.environ.get("ACTIONBASE_DEMO_API_BASE", "").strip()
        if not key:
            return None
        if len(key) > 1024 or any(not 33 <= ord(character) <= 126 for character in key):
            raise ValueError("ACTIONBASE_DEMO_API_KEY must be a valid bearer credential.")
        model = model or DEFAULT_MODEL
        if len(model) > 200 or any(character.isspace() or ord(character) < 32 for character in model):
            raise ValueError("ACTIONBASE_DEMO_MODEL must be a valid model name.")
        base = base or DEFAULT_API_BASE
        if len(base) > 2048 or any(character.isspace() or ord(character) < 32 for character in base):
            raise ValueError("ACTIONBASE_DEMO_API_BASE must be a valid API URL.")
        try:
            endpoint = urlsplit(base)
            port = endpoint.port
        except ValueError:
            raise ValueError("ACTIONBASE_DEMO_API_BASE must be a valid API URL.") from None
        host = endpoint.hostname
        if (not host or endpoint.username is not None or endpoint.query or endpoint.fragment
                or port == 0 or "\\" in base
                or (endpoint.scheme != "https" and not (
                    endpoint.scheme == "http" and host in {"127.0.0.1", "::1", "localhost"}
                ))):
            raise ValueError("ACTIONBASE_DEMO_API_BASE must use HTTPS or loopback HTTP.")
        if key in model or key in base:
            raise ValueError("Set the credential only in ACTIONBASE_DEMO_API_KEY.")
        path = endpoint.path.rstrip("/") or "/v1"
        return cls(key, model, urlunsplit((endpoint.scheme, endpoint.netloc, path, "", "")))

    def complete(self, messages, *, trace=None):
        _, _, reply = self.request(messages, stream=False, trace=trace)
        return reply

    def chat(self, messages, *, tools, trace=None):
        _, _, completion = self._request(messages, stream=False, tools=tools, trace=trace)
        return completion

    def request(self, messages, *, stream, include_usage=False, trace=None):
        content_type, data, completion = self._request(
            messages, stream=stream, include_usage=include_usage, trace=trace,
        )
        return content_type, data, completion["content"]

    def stream_completion(self, messages, *, tools, include_usage=False, trace=None):
        """Yield checked provider frames for the opt-in native progress path."""
        url = self.api_base if self.api_base.endswith(COMPLETIONS_PATH) else self.api_base + COMPLETIONS_PATH
        endpoint = urlsplit(url)
        if not endpoint.hostname or endpoint.username is not None or endpoint.query or endpoint.fragment:
            raise ModelError("The model API URL is invalid.")
        if endpoint.scheme == "https":
            connect = HTTPSConnection
        elif endpoint.scheme == "http" and endpoint.hostname in {"localhost", "127.0.0.1", "::1"}:
            connect = HTTPConnection
        else:
            raise ModelError("The model API URL is invalid.")

        started = monotonic()
        request_id = uuid4().hex

        def observe(action, **detail):
            trace_event(trace, "live", action, model=self.model, requestId=request_id, **detail)

        body = {"model": self.model, "messages": messages, "stream": True}
        if tools:
            body["tools"] = tools
        if include_usage:
            body["stream_options"] = {"include_usage": True}
        try:
            data = json.dumps(body, allow_nan=False).encode()
        except (TypeError, ValueError, RecursionError):
            raise ModelError("The model API request is invalid.") from None
        if len(data) > MAX_RESPONSE_BYTES:
            raise ModelError("The model API request exceeded the demo limit.")
        observe("Request completion")
        connection = connect(endpoint.hostname, endpoint.port, timeout=STREAM_IDLE_SECONDS)
        timer = None
        try:
            connection.connect()
            timer = Timer(max(0, STREAM_SECONDS - (monotonic() - started)), _stop_socket, (connection.sock,))
            timer.daemon = True
            timer.start()
            connection.request("POST", endpoint.path, body=data, headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
                "Accept": "text/event-stream",
            })
            with connection.getresponse() as response:
                if response.status != 200:
                    raise ModelError(f"The model API returned HTTP {response.status}.")
                if response.headers.get_content_type() != "text/event-stream":
                    raise _invalid_stream()
                yield from _stream_frames(response, self.api_key, bool(tools))
        except (HTTPException, OSError, ValueError):
            observe("Completion failed", durationMs=round((monotonic() - started) * 1000))
            raise ModelError("Could not stream the model API response.") from None
        except ModelError:
            observe("Completion failed", durationMs=round((monotonic() - started) * 1000))
            raise
        finally:
            if timer is not None:
                timer.cancel()
            connection.close()
        observe("Completion received", status=200, durationMs=round((monotonic() - started) * 1000))

    def _request(self, messages, *, stream, include_usage=False, tools=None, trace=None):
        body = {"model": self.model, "messages": messages, "stream": stream}
        if stream and include_usage:
            body["stream_options"] = {"include_usage": True}
        if tools:
            body["tools"] = tools
        request_id = uuid4().hex
        started = monotonic()

        def observe(action, **detail):
            trace_event(trace, "live", action, model=self.model, requestId=request_id, **detail)

        observe("Request completion", payload=_redact(body, self.api_key))
        url = self.api_base if self.api_base.endswith(COMPLETIONS_PATH) else self.api_base + COMPLETIONS_PATH
        request = Request(
            url,
            data=json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with build_opener(_NoRedirect()).open(request, timeout=15) as response:
                data = response.read(MAX_RESPONSE_BYTES + 1)
                status = response.status
            if len(data) > MAX_RESPONSE_BYTES:
                raise ModelError("The model API response exceeded the demo limit.")
            completion = {"content": _parse_stream(data)} if stream else _chat_completion(data)
            if not tools and completion.get("toolCalls"):
                raise ModelError("The model API returned an unrequested tool call.")
            # The runtime receives the provider body. Fail the turn if the provider
            # returned bearer material, including text split across streaming deltas.
            escaped_key = json.dumps(self.api_key, ensure_ascii=True)[1:-1].encode()
            if (self.api_key in (completion["content"] or "")
                    or self.api_key.encode() in data or escaped_key in data
                    or self.api_key in json.dumps(completion, ensure_ascii=False)):
                raise ModelError("The model API returned a response containing the credential.")
        except HTTPError as error:
            status = error.code
            error.close()
            observe("Completion failed", status=status, durationMs=round((monotonic() - started) * 1000))
            raise ModelError(f"The model API returned HTTP {status}.") from None
        except (URLError, HTTPException, TimeoutError, OSError, ValueError):
            observe("Completion failed", durationMs=round((monotonic() - started) * 1000))
            raise ModelError("Could not reach the model API.") from None
        except ModelError:
            observe("Completion failed", durationMs=round((monotonic() - started) * 1000))
            raise
        observe("Completion received", status=status, durationMs=round((monotonic() - started) * 1000),
                payload=_redact(completion, self.api_key))
        content_type = "text/event-stream" if stream else "application/json; charset=utf-8"
        return content_type, data, completion
