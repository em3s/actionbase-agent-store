#!/usr/bin/env python3
"""Verify the opt-in native ZeroClaw bridge against a synthetic SSE provider."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from threading import Event, Thread
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from claw_adapters.provider import LiveProvider, ModelError
from claw_adapters.stub_model import openai_stub
from zeroclaw_snapshot import TOOL_NAME


KEY = "sk-dummy-native-stream-secret"
LOCAL_BEARER = "local-model-fixture"
MESSAGE = "Synthetic input."
DONE = b"data: [DONE]\n\n"


def chunk(delta, reason=None):
    return {"choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}


@contextmanager
def upstream(respond):
    observed = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            observed.append((self.path, dict(self.headers), body))
            respond(self, body)

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield LiveProvider(KEY, "provider-fixture", f"http://127.0.0.1:{server.server_port}/v1"), observed
        finally:
            server.shutdown()
            thread.join()


def start_sse(handler):
    handler.send_response(200)
    handler.send_header("Content-Type", "text/event-stream")
    handler.end_headers()


def send(handler, frame):
    wire = frame if isinstance(frame, bytes) else b"data: " + json.dumps(frame).encode() + b"\n\n"
    handler.wfile.write(wire)
    handler.wfile.flush()


def fixture_request(base, *, stream=True, tools=False):
    body = {"model": "local-model", "stream": stream, "messages": [
        {"role": "system", "content": "Synthetic runtime fixture."},
        {"role": "user", "content": MESSAGE},
    ]}
    if tools:
        body["tools"] = [{"type": "function", "function": {"name": TOOL_NAME}}]
    return Request(base + "/chat/completions", json.dumps(body).encode(), headers={
        "Authorization": f"Bearer {LOCAL_BEARER}",
        "Content-Type": "application/json",
        "X-Local-Only": "fixture",
    })


def frame_from(response):
    line = response.readline()
    assert line.startswith(b"data: ")
    assert response.readline() == b"\n"
    return json.loads(line[6:])


def verify_stream():
    released = Event()
    aggregate = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5}

    def respond(handler, _body):
        start_sse(handler)
        send(handler, {**chunk({"role": "assistant"}), "id": f"private-{KEY}"})
        send(handler, chunk({"content": "Safe first frame. "}))
        assert released.wait(8), "the proxy waited for the full provider response"
        send(handler, chunk({"content": "Second frame. "}))
        send(handler, chunk({"content": "Final text."}, "stop"))
        send(handler, {"choices": [], "usage": aggregate})
        send(handler, DONE)

    with upstream(respond) as (provider, observed):
        with openai_stub(MESSAGE, [], provider=provider, native_zeroclaw=True, native_live_progress=True) as base:
            try:
                with urlopen(fixture_request(base), timeout=5) as response:
                    assert frame_from(response)["choices"][0]["delta"] == {"role": "assistant"}
                    assert frame_from(response)["choices"][0]["delta"] == {"content": "Safe first frame. "}
                    released.set()
                    body = response.read()
            finally:
                released.set()
        assert KEY.encode() not in body and LOCAL_BEARER.encode() not in body
        assert body.index(b"Second frame") < body.index(b"Final text") < body.index(DONE)
        assert len(observed) == 1
        url, headers, body = observed[0]
        headers = {name.lower(): value for name, value in headers.items()}
        assert url == "/v1/chat/completions" and body["stream"] is True
        assert headers["authorization"] == f"Bearer {KEY}" and "x-local-only" not in headers
        assert headers["accept"] == "text/event-stream"
        assert body["messages"] == [{"role": "user", "content": MESSAGE}]


def verify_split_secret():
    def respond(handler, _body):
        start_sse(handler)
        send(handler, chunk({"content": "Safe text. " + KEY[:10]}))
        send(handler, chunk({"content": KEY[10:21]}))
        send(handler, chunk({"content": KEY[21:]}, "stop"))
        send(handler, DONE)

    with upstream(respond) as (provider, _):
        trace = []
        try:
            with openai_stub(MESSAGE, [], provider=provider, native_zeroclaw=True, native_live_progress=True,
                             trace=lambda *entry: trace.append(entry)) as base:
                with urlopen(fixture_request(base), timeout=5) as response:
                    wire = response.read()
        except ModelError as error:
            assert "credential" in str(error)
        else:
            raise AssertionError("Accepted a split credential")
        assert b"Safe text." in wire and DONE not in wire
        assert KEY.encode() not in wire and KEY[:10].encode() not in wire and KEY[10:21].encode() not in wire
        assert KEY not in repr(trace)


def verify_tool(*, valid):
    def respond(handler, _body):
        start_sse(handler)
        send(handler, chunk({"tool_calls": [{"index": 0, "id": "call_upstream", "type": "function",
                                            "function": {"name": TOOL_NAME[:8], "arguments": '{"last_'}}]}))
        send(handler, chunk({"tool_calls": [{"index": 0, "function": {
            "name": TOOL_NAME[8:], "arguments": 'n":2}' if valid else 'n":"private-invalid"}',
        }}]}, "tool_calls"))
        send(handler, DONE)

    with upstream(respond) as (provider, _):
        if not valid:
            try:
                with openai_stub(MESSAGE, [], provider=provider, tools_enabled=True,
                                 native_zeroclaw=True, native_live_progress=True) as base:
                    try:
                        urlopen(fixture_request(base, tools=True), timeout=5)
                    except HTTPError as error:
                        assert error.code == 400 and b"private-invalid" not in error.read()
                        error.close()
                    else:
                        raise AssertionError("Exposed an unauthorized tool frame")
            except ModelError:
                return
            raise AssertionError("The invalid tool did not fail the runtime")

        with openai_stub(MESSAGE, [], provider=provider, tools_enabled=True,
                         native_zeroclaw=True, native_live_progress=True) as base:
            with urlopen(fixture_request(base, tools=True), timeout=5) as response:
                assert frame_from(response)["choices"][0]["delta"] == {"role": "assistant"}
                choice = frame_from(response)["choices"][0]
                call = choice["delta"]["tool_calls"][0]
                assert call["id"] != "call_upstream"
                assert call["index"] == 0 and call["function"]["name"] == TOOL_NAME
                assert json.loads(call["function"]["arguments"]) == {"last_n": 2}
                assert frame_from(response)["choices"][0]["finish_reason"] == "tool_calls"
                assert response.read() == DONE


def verify_stream_deadline():
    released = Event()

    def respond(handler, _body):
        start_sse(handler)
        send(handler, chunk({"content": "First frame."}))
        send(handler, b"data: {")
        released.wait(5)

    with upstream(respond) as (provider, _), patch("claw_adapters.provider.STREAM_SECONDS", 0.5):
        started = monotonic()
        try:
            with openai_stub(MESSAGE, [], provider=provider, native_zeroclaw=True, native_live_progress=True) as base:
                try:
                    with urlopen(fixture_request(base), timeout=3) as response:
                        wire = response.read()
                finally:
                    released.set()
        except ModelError:
            assert monotonic() - started < 2, "the total response deadline failed"
        else:
            raise AssertionError("The truncated provider stream was accepted")
        assert b"First frame." in wire and DONE not in wire


def verify_duplicate_frame():
    def respond(handler, _body):
        start_sse(handler)
        send(handler, b'data: {"choices":[],"choices":[]}\n\n')
        send(handler, DONE)

    with upstream(respond) as (provider, _):
        try:
            with openai_stub(MESSAGE, [], provider=provider, native_zeroclaw=True, native_live_progress=True) as base:
                try:
                    urlopen(fixture_request(base), timeout=5)
                except HTTPError as error:
                    assert error.code == 502 and b"choices" not in error.read()
                    error.close()
                else:
                    raise AssertionError("Duplicate JSON properties were accepted")
        except ModelError:
            return
        raise AssertionError("The invalid provider frame did not fail the runtime")


def verify_final_only():
    completion = {"choices": [{"message": {"content": "Normal non-stream completion."}}]}

    def respond(handler, body):
        assert body["stream"] is False
        data = json.dumps(completion).encode()
        handler.send_response(200)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(data)))
        handler.end_headers()
        handler.wfile.write(data)

    with upstream(respond) as (provider, _):
        with openai_stub(MESSAGE, [], provider=provider, native_zeroclaw=True, native_live_progress=True) as base:
            with urlopen(fixture_request(base, stream=False), timeout=5) as response:
                assert response.headers.get_content_type() == "application/json"
                assert json.load(response) == completion


if __name__ == "__main__":
    verify_stream()
    verify_split_secret()
    verify_tool(valid=True)
    verify_tool(valid=False)
    verify_stream_deadline()
    verify_duplicate_frame()
    verify_final_only()
    print("Native live bridge passed incremental order, header scope, split credentials, tool validation, "
          "stream deadline and malformed-frame rejection, and non-stream parity.")
