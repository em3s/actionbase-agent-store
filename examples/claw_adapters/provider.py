"""Send demo model requests to an OpenAI-compatible chat completions endpoint."""

from dataclasses import dataclass, field
from http.client import HTTPException
import json
import os
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4


MAX_RESPONSE_BYTES = 4 * 1024 * 1024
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
