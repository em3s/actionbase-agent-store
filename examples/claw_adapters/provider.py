"""Send demo model requests to an OpenAI-compatible chat completions endpoint."""

from dataclasses import dataclass, field
from functools import partial
from http.client import HTTPException, HTTPSConnection
from ipaddress import ip_address
import json
import os
import socket
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener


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


def _blocked_address(host, allow_loopback):
    name = host.rstrip(".").lower()
    if name == "localhost" or name.endswith(".localhost"):
        return not allow_loopback
    try:
        address = ip_address(host.split("%", 1)[0])
    except ValueError:
        return False
    address = getattr(address, "ipv4_mapped", None) or address
    if address.is_loopback:
        return not allow_loopback
    return not address.is_global or address.is_multicast or address.is_reserved


def _connect_to_allowed_address(address, timeout, source_address, *, allow_loopback):
    # Dial the validated IP directly so DNS rebinding cannot change it.
    # HTTPS still verifies the hostname provided by the caller.
    host, port = address
    for family, socktype, protocol, _, target in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
        if _blocked_address(target[0], allow_loopback):
            continue
        connection = socket.socket(family, socktype, protocol)
        try:
            connection.settimeout(timeout)
            if source_address:
                connection.bind(source_address)
            connection.connect(target)
            return connection
        except OSError:
            connection.close()
    raise OSError("No reachable model endpoint allowed by the demo.")


class _RestrictedHTTPSConnection(HTTPSConnection):
    def __init__(self, *args, allow_loopback, **options):
        super().__init__(*args, **options)
        self._create_connection = partial(_connect_to_allowed_address, allow_loopback=allow_loopback)


class _RestrictedHTTPSHandler(HTTPSHandler):
    def __init__(self, allow_loopback):
        super().__init__()
        self.connection = partial(_RestrictedHTTPSConnection, allow_loopback=allow_loopback)

    def https_open(self, request):
        return self.do_open(self.connection, request, context=self._context)


def trace_event(trace, mode, operation, **detail):
    if trace is not None:
        trace("Model", operation, {"mode": mode, **detail})


def _completion_text(body):
    try:
        text = body["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        raise ModelError("The model API did not return a text completion.") from None
    if not isinstance(text, str) or not text.strip():
        raise ModelError("The model API did not return a text completion.")
    return text


def _parse_completion(data, stream):
    try:
        if not stream:
            return _completion_text(json.loads(data))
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
    # None means the endpoint is configured by the server operator.
    allow_loopback: bool | None = None

    @classmethod
    def from_environment(cls):
        key = os.environ.get("ACTIONBASE_DEMO_API_KEY", "").strip()
        model = os.environ.get("ACTIONBASE_DEMO_MODEL", "").strip()
        base = os.environ.get("ACTIONBASE_DEMO_API_BASE", "").strip()
        if not key:
            if base or model:
                raise ValueError("Set ACTIONBASE_DEMO_API_KEY to enable live model requests.")
            return None
        if not model:
            raise ValueError("Set ACTIONBASE_DEMO_MODEL to enable live model requests.")
        return cls.from_settings(key, model, base)

    @classmethod
    def from_settings(cls, key, model="", base="", *, allow_loopback=None):
        if not isinstance(key, str) or not isinstance(model, str) or not isinstance(base, str):
            raise ValueError("Enter an API key, a model name, and an API URL as text.")
        key, model, base = key.strip(), model.strip(), base.strip()
        if not key or len(key) > 1024 or any(not 33 <= ord(character) <= 126 for character in key):
            raise ValueError("Enter a valid OpenAI API key.")
        model = model or DEFAULT_MODEL
        if len(model) > 200 or any(character.isspace() or ord(character) < 32 for character in model):
            raise ValueError("Enter a valid OpenAI model name.")
        base = base or DEFAULT_API_BASE
        if len(base) > 2048 or any(character.isspace() or ord(character) < 32 for character in base):
            raise ValueError("Enter a valid OpenAI API URL.")
        try:
            endpoint = urlsplit(base)
            port = endpoint.port
        except ValueError:
            raise ValueError("Enter a valid OpenAI API URL.") from None
        host = endpoint.hostname
        if (not host or endpoint.username is not None or endpoint.query or endpoint.fragment
                or port == 0 or "\\" in base
                or (endpoint.scheme != "https" and not (
                    endpoint.scheme == "http" and host in {"127.0.0.1", "::1", "localhost"}
                ))):
            raise ValueError("Use an HTTPS API URL or an HTTP loopback API URL.")
        if allow_loopback is not None and _blocked_address(host, allow_loopback):
            raise ValueError("Enter a public API URL. Loopback requires server opt-in.")
        if key in model or key in base:
            raise ValueError("Enter the API key in its settings field only.")
        path = endpoint.path.rstrip("/") or "/v1"
        return cls(key, model, urlunsplit((endpoint.scheme, endpoint.netloc, path, "", "")), allow_loopback)

    def complete(self, messages, *, trace=None):
        _, _, reply = self.request(messages, stream=False, trace=trace)
        return reply

    def request(self, messages, *, stream, include_usage=False, trace=None):
        body = {"model": self.model, "messages": messages, "stream": stream}
        if stream and include_usage:
            body["stream_options"] = {"include_usage": True}
        trace_event(trace, "live", "Request completion", payload=_redact(body, self.api_key))
        url = self.api_base if self.api_base.endswith(COMPLETIONS_PATH) else self.api_base + COMPLETIONS_PATH
        request = Request(
            url,
            data=json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"},
            method="POST",
        )
        handlers = [_NoRedirect()]
        if self.allow_loopback is not None:
            handlers.extend([ProxyHandler({}), _RestrictedHTTPSHandler(self.allow_loopback)])
        try:
            with build_opener(*handlers).open(request, timeout=15) as response:
                data = response.read(MAX_RESPONSE_BYTES + 1)
                status = response.status
            if len(data) > MAX_RESPONSE_BYTES:
                raise ModelError("The model API response exceeded the demo limit.")
            reply = _parse_completion(data, stream)
            # The runtime receives the provider body. Fail the turn if the provider
            # returned bearer material, including text split across streaming deltas.
            escaped_key = json.dumps(self.api_key, ensure_ascii=True)[1:-1].encode()
            if self.api_key in reply or self.api_key.encode() in data or escaped_key in data:
                raise ModelError("The model API returned a response containing the credential.")
        except HTTPError as error:
            status = error.code
            error.close()
            trace_event(trace, "live", "Completion failed", status=status)
            raise ModelError(f"The model API returned HTTP {status}.") from None
        except (URLError, HTTPException, TimeoutError, OSError, ValueError):
            trace_event(trace, "live", "Completion failed")
            raise ModelError("Could not reach the model API.") from None
        except ModelError:
            trace_event(trace, "live", "Completion failed")
            raise
        trace_event(trace, "live", "Completion received", status=status, payload=_redact(reply, self.api_key))
        content_type = "text/event-stream" if stream else "application/json; charset=utf-8"
        return content_type, data, reply
