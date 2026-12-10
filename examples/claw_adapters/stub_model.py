"""Loopback model for demo runtimes, with optional live provider forwarding."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock, Thread
from urllib.parse import urlsplit

from .provider import ModelError, trace_event

MAX_REQUEST_BYTES = 1024 * 1024
COMPLETIONS = "/v1/chat/completions"
MODEL_ROUTES = {"/v1/models", "/api/v1/models"}
JSON_PROMPT_MARKER = "Demo conversation input (JSON):"
USAGE = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}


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
def openai_stub(message, turns, *, model="demo-model", provider=None, trace=None):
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
            if provider is not None:
                options = body.get("stream_options")
                try:
                    content_type, response, _ = provider.request(
                        conversation, stream=body.get("stream") is True,
                        include_usage=isinstance(options, dict) and options.get("include_usage") is True,
                        trace=trace,
                    )
                except ModelError as error:
                    with proof_lock:
                        provider_failure = error
                    self._json(502, {"error": {"message": str(error), "type": "model_error"}})
                    return
                self._send(200, content_type, response)
                return

            trace_event(trace, "stub", "Request completion", payload=conversation)
            requested_model = body.get("model")
            model_id = requested_model if isinstance(requested_model, str) and requested_model else model
            metadata = {"id": "chatcmpl-local-demo", "created": 0, "model": model_id}
            trace_event(trace, "stub", "Completion received", status=200, payload=reply)
            if body.get("stream") is True:
                chunks = [
                    {"choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]},
                    {"choices": [{"index": 0, "delta": {"content": reply}, "finish_reason": None}]},
                    {"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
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
                    "index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": reply},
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
                if not verified:
                    raise RuntimeError("The runtime did not complete a verified call to the local model")
        finally:
            server.shutdown()
            thread.join()
            if provider_failure is not None:
                raise provider_failure
