#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Run a localhost chat demo using configured agent runtimes and Agent Store."""

import argparse
import asyncio
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
from shutil import which
from subprocess import SubprocessError
from tempfile import TemporaryDirectory
from threading import Lock
from urllib.error import URLError
from uuid import uuid4

from loguru import logger
from nanobot import Nanobot, SessionTurnPersisted
from nanobot.agent.context import ContextBuilder
from nanobot.agent.loop import AgentLoop
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.config.schema import Config
from nanobot.providers.base import LLMResponse
from nanobot.session.manager import Session, SessionManager

from nanobot_turn import DemoModel, request
from demo_trace import DemoTrace
from claw_adapters.provider import DEFAULT_API_BASE, DEFAULT_MODEL, LiveProvider, ModelError


ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/demo.css": ("demo.css", "text/css; charset=utf-8"),
    "/demo.js": ("demo.js", "text/javascript; charset=utf-8"),
}
WINDOW_SIZE = 20
MAX_MESSAGE = 2000
MAX_REQUEST = 16_384
SESSION_KEY = "web:demo"
RUNTIME_NAMES = {
    "nanobot": "nanobot",
    "openclaw": "OpenClaw",
    "zeroclaw": "ZeroClaw",
    "picoclaw": "PicoClaw",
    "hermes": "Hermes Agent",
    "nanoclaw": "NanoClaw",
}


class WebDemoModel(DemoModel):
    def __init__(self, message, provider=None, trace=None):
        super().__init__(provider_name="demo")
        self.message = message
        self.provider = provider
        self.trace = trace
        self.failure = None

    async def chat(self, messages, **kwargs):
        if self.provider:
            # This text-only demo sends chat messages, without runtime workspace metadata.
            conversation = [{"role": item["role"], "content": item["content"]}
                            for item in messages if item.get("role") in {"user", "assistant"}]
            try:
                if not conversation or conversation[-1]["role"] != "user":
                    raise ModelError("nanobot did not pass the current user message.")
                conversation[-1]["content"] = self.message
                reply = await asyncio.to_thread(self.provider.complete, conversation, trace=self.trace)
            except ModelError as error:
                self.failure = error
                raise
            return LLMResponse(content=reply)
        if self.trace:
            self.trace("Model", "demo.request", {"messages": messages})
        prompts = [message["content"] for message in messages if message["role"] == "user"]
        reply = f"You said: {self.message}"
        if len(prompts) > 1:
            reply += f"\n\nPrevious message: {prompts[-2]}"
        if self.trace:
            self.trace("Model", "demo.response", {"content": reply})
        return LLMResponse(content=reply)


async def run_nanobot(message, turns, provider=None, trace=None):
    captured = []
    with TemporaryDirectory(prefix="nanobot-web-") as directory:
        root = Path(directory)
        workspace = root / "workspace"
        workspace.mkdir()
        sessions = SessionManager(workspace, sessions_root=root / "sessions")
        if turns:
            history = Session(key=SESSION_KEY)
            for turn in turns:
                for item in turn["payload"]["messages"]:
                    history.add_message(item["role"], item["content"])
            sessions.save(history)

        config = Config()
        config.agents.defaults.workspace = str(workspace)
        config.agents.defaults.model = "demo-model"
        model = WebDemoModel(message, provider, trace)
        loop = AgentLoop.from_config(
            config,
            context_builder=ContextBuilder(workspace),
            provider=model,
            tool_registry=ToolRegistry(),
            session_manager=sessions,
        )
        async with Nanobot(loop) as bot:
            async def capture_turn(event: SessionTurnPersisted):
                if event.context.session_key != SESSION_KEY:
                    return
                snapshot = await bot.sessions.get(SESSION_KEY)
                if snapshot is None:
                    return
                pair = [
                    {"role": item["role"], "content": item["content"]}
                    for item in snapshot.messages[-2:]
                ]
                if [item["role"] for item in pair] == ["user", "assistant"]:
                    captured.append((f"nanobot:{event.turn_id}", {"messages": pair}))

            unsubscribe = bot.runtime.on_session_turn_persisted(capture_turn)
            try:
                await bot.run(message, session_key=SESSION_KEY)
            finally:
                unsubscribe()

    # nanobot handles provider errors internally. Only finished model replies
    # may become turns in Agent Store.
    if model.failure is not None:
        raise model.failure from None
    if len(captured) != 1:
        raise RuntimeError("nanobot did not produce one persisted turn")
    return captured[0]


class RequestError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Conversation:
    def __init__(self, base_url, member_id, through_turn, external_runtimes=None, provider=None):
        self.turns_url = f"{base_url.rstrip('/')}/agent-store/v1/conversations/{member_id}/turns"
        self.member_id = member_id
        self.through_turn = through_turn
        self.pending = None
        self.lock = Lock()
        self.external_runtimes = external_runtimes or {}
        self.provider = provider
        self.trace = DemoTrace(member_id, os.getenv("ACTIONBASE_AGENT_STORE_TRACE_FILE"))

    def read_window(self, turn_number=None):
        if self.through_turn == 0:
            return []
        query = f"limit={WINDOW_SIZE}&throughTurn={self.through_turn}"
        path = f"/agent-store/v1/conversations/{self.member_id}/turns?{query}"
        headers = {"X-Actionbase-Trace-Turn": str(turn_number)} if turn_number is not None else None
        with self.trace.step("Demo → Actionbase", "GET turn window", method="GET", path=path,
                             turnNumber=turn_number) as observed:
            status, body = request(f"{self.turns_url}?{query}", headers=headers)
            observed.update(status=status, response=body)
        return body["turns"]

    def state(self):
        with self.lock:
            return {
                "memberId": str(self.member_id),
                "throughTurn": self.through_turn,
                "turns": self.read_window(),
                "defaultProvider": "live",
                "openai": {
                    "apiBase": self.provider.api_base if self.provider else DEFAULT_API_BASE,
                    "model": self.provider.model if self.provider else DEFAULT_MODEL,
                    "configured": self.provider is not None,
                },
                "providerModes": [
                    {"id": "live", "label": "OpenAI", "enabled": True},
                    {"id": "demo", "label": "Local stub", "enabled": True},
                ],
                "runtimes": [
                    {"id": name, "label": label, "liveEnabled": True,
                     "enabled": name == "nanobot" or name in self.external_runtimes}
                    for name, label in RUNTIME_NAMES.items()
                ],
            }

    def append(self, message, through_turn, runtime="nanobot", provider_mode="demo", provider_override=None):
        with self.lock:
            if through_turn != self.through_turn:
                raise RequestError(HTTPStatus.CONFLICT, "Chat changed. Reload history and try again.")
            if runtime != "nanobot" and runtime not in self.external_runtimes:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
            if provider_mode not in {"demo", "live"}:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured model.")
            provider = (provider_override or self.provider) if provider_mode == "live" else None
            if provider_mode == "live" and provider is None:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Enter an OpenAI API key or select Local stub.")
            turn_number = through_turn + 1
            with self.trace.step("Browser → Demo", "POST /api/turns",
                                 runtime=runtime, turnNumber=turn_number) as observed:
                result = self._append_turn(message, turn_number, runtime, provider_mode, provider)
                observed["status"] = 202
                return result

    def _append_turn(self, message, turn_number, runtime, provider_mode, provider):
        model_config = (provider.api_base, provider.model) if provider else None
        turn_request = (message, runtime, provider_mode, model_config)
        if self.pending:
            if turn_request != self.pending[0]:
                raise RequestError(HTTPStatus.CONFLICT, "Retry with the same message, runtime, and model.")
        else:
            history = self.read_window(turn_number)

            def model_trace(component, action, detail):
                self.trace.record(component, action, **(detail | {"turnNumber": turn_number}))

            try:
                with self.trace.step(runtime, "Run turn", provider=provider_mode,
                                     turnNumber=turn_number, contextTurns=len(history)) as observed:
                    if runtime == "nanobot":
                        event_id, payload = asyncio.run(run_nanobot(message, history, provider, model_trace))
                    else:
                        run_turn, executable = self.external_runtimes[runtime]
                        event_id, payload = run_turn(message, history, executable,
                                                     provider=provider, trace=model_trace)
                    messages = payload["messages"]
                    if any(config.api_key in row["content"]
                           for config in (provider, self.provider) if config for row in messages):
                        raise ModelError("The model API returned a response containing the credential.")
                    observed.update(eventId=event_id, messages=messages)
            except (OSError, RuntimeError, SubprocessError, ValueError) as error:
                label = RUNTIME_NAMES[runtime]
                raise RequestError(HTTPStatus.BAD_GATEWAY, f"{label} could not complete the turn.") from error
            self.pending = (turn_request, {
                "eventId": event_id,
                "turnNumber": turn_number,
                "payload": {**payload, "runtime": runtime},
            })
        event = self.pending[1]
        with self.trace.step("Demo → Actionbase", "POST turn", method="POST",
                             turnNumber=turn_number, eventId=event["eventId"], request=event) as observed:
            status, ack = request(self.turns_url, body=event)
            observed.update(status=status, response=ack)
        if status != 202 or ack.get("eventId") != event["eventId"]:
            raise RuntimeError("Agent Store returned an unexpected acknowledgment")
        self.through_turn = event["turnNumber"]
        self.pending = None
        return {"throughTurn": self.through_turn, "runtime": runtime}


def create_handler(conversation):
    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, data, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(data)

        def json_reply(self, status, payload):
            self.respond(status, json.dumps(payload).encode(), "application/json; charset=utf-8")

        def check_origin(self):
            host = f"127.0.0.1:{self.server.server_port}"
            origin = self.headers.get("Origin")
            if self.headers.get("Host") != host or (origin and origin != f"http://{host}"):
                raise RequestError(HTTPStatus.FORBIDDEN, "Open the demo at its printed localhost URL.")

        def guard(self, action):
            try:
                self.check_origin()
                action()
            except RequestError as error:
                self.json_reply(error.status, {"error": str(error)})
            except (URLError, TimeoutError):
                self.json_reply(HTTPStatus.SERVICE_UNAVAILABLE, {
                    "error": "Agent Store is unavailable. Check the server and retry.",
                })
            except (KeyError, RuntimeError, ValueError):
                self.json_reply(HTTPStatus.BAD_GATEWAY, {"error": "Could not complete the demo turn."})

        def do_GET(self):
            def get():
                if self.path == "/api/state":
                    self.json_reply(HTTPStatus.OK, conversation.state())
                elif self.path.partition("?")[0] == "/api/trace":
                    _, separator, query = self.path.partition("?")
                    scope = None
                    if separator:
                        value = query.removeprefix("turn=")
                        if value == query:
                            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid trace turn.")
                        if value in {"latest", "history"}:
                            scope = value
                        elif len(value) <= 19 and value.isascii() and value.isdecimal() and int(value) > 0:
                            scope = int(value)
                        else:
                            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid trace turn.")
                    self.json_reply(HTTPStatus.OK, conversation.trace.snapshot(scope))
                elif self.path in ASSETS:
                    name, content_type = ASSETS[self.path]
                    page = Path(__file__).with_name("nanobot_web") / name
                    self.respond(HTTPStatus.OK, page.read_bytes(), content_type)
                else:
                    raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")
            self.guard(get)

        def do_POST(self):
            def post():
                if self.path != "/api/turns":
                    raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 < length <= MAX_REQUEST or self.headers.get_content_type() != "application/json":
                        raise ValueError("invalid request")
                    payload = json.loads(self.rfile.read(length))
                    if not isinstance(payload, dict):
                        raise ValueError("invalid request")
                    message = payload.get("message")
                    through_turn = payload.get("throughTurn")
                    runtime = payload.get("runtime", "nanobot")
                    provider_mode = payload.get("provider", "demo")
                    if not isinstance(message, str) or not 1 <= len(message.strip()) <= MAX_MESSAGE:
                        raise ValueError("invalid message")
                    if type(through_turn) is not int or through_turn < 0:
                        raise ValueError("invalid turn number")
                except (ValueError, UnicodeError):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a message of 1–2,000 characters.") from None
                if not isinstance(runtime, str) or runtime not in RUNTIME_NAMES:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
                if not isinstance(provider_mode, str) or provider_mode not in {"demo", "live"}:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured model.")
                if message.lstrip().startswith("/"):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a chat message without a slash command.")
                provider_override = None
                if "openai" in payload:
                    settings = payload["openai"]
                    if provider_mode != "live" or not isinstance(settings, dict):
                        raise RequestError(HTTPStatus.BAD_REQUEST, "OpenAI settings require the OpenAI provider.")
                    try:
                        provider_override = LiveProvider.from_settings(
                            settings.get("apiKey"), settings.get("model", ""), settings.get("apiBase", ""),
                            allow_loopback=os.getenv("ACTIONBASE_DEMO_ALLOW_BROWSER_LOOPBACK") == "true",
                        )
                    except ValueError as error:
                        raise RequestError(HTTPStatus.BAD_REQUEST, str(error)) from None
                if any(config.api_key in message for config in (provider_override, conversation.provider) if config):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Enter the API key in its settings field only.")
                result = conversation.append(message.strip(), through_turn, runtime, provider_mode, provider_override)
                self.json_reply(HTTPStatus.ACCEPTED, result)
            self.guard(post)

    return Handler


def configure_runtimes(parser, settings):
    runtimes = {}
    for setting in settings:
        name, separator, command = setting.partition("=")
        if not separator or name == "nanobot" or name not in RUNTIME_NAMES or name in runtimes:
            parser.error("use --runtime NAME=EXECUTABLE once per external runtime")
        executable = which(str(Path(command).expanduser())) if command else None
        if not executable:
            parser.error(f"{name} requires an executable file")
        try:
            adapter = import_module(f"claw_adapters.{name}")
        except ImportError:
            parser.error(f"could not load the {name} adapter")
        run_turn = getattr(adapter, "run_turn", None)
        if not callable(run_turn):
            parser.error(f"the {name} adapter has no run_turn entry point")
        runtimes[name] = (run_turn, str(Path(executable).absolute()))
    return runtimes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--member-id", type=int, default=(uuid4().int % (2**63 - 1)) + 1)
    parser.add_argument("--through-turn", type=int, default=0,
                        help="Last accepted turn when reopening an existing member")
    parser.add_argument("--runtime", action="append", default=[], metavar="NAME=EXECUTABLE",
                        help="Enable an external runtime. Repeat for each executable.")
    args = parser.parse_args()
    if not 1 <= args.member_id < 2**63 or not 0 <= args.through_turn < 2**63:
        parser.error("member ID and through-turn must be within the signed 64-bit range")
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")
    logger.disable("nanobot")
    try:
        provider = LiveProvider.from_environment()
    except (ModelError, ValueError) as error:
        parser.error(str(error))
    conversation = Conversation(args.base_url, args.member_id, args.through_turn,
                                configure_runtimes(parser, args.runtime), provider)
    with ThreadingHTTPServer(("127.0.0.1", args.port), create_handler(conversation)) as server:
        print(f"Open http://127.0.0.1:{server.server_port} (member {args.member_id})", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
