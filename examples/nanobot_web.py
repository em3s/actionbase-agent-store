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
    def __init__(self, message):
        super().__init__(provider_name="demo")
        self.message = message

    async def chat(self, messages, **kwargs):
        prompts = [message["content"] for message in messages if message["role"] == "user"]
        reply = f"You said: {self.message}"
        if len(prompts) > 1:
            reply += f"\n\nPrevious message: {prompts[-2]}"
        return LLMResponse(content=reply)


async def run_nanobot(message, turns):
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
        loop = AgentLoop.from_config(
            config,
            context_builder=ContextBuilder(workspace),
            provider=WebDemoModel(message),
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

    if len(captured) != 1:
        raise RuntimeError("nanobot did not produce one persisted turn")
    return captured[0]


class RequestError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class Conversation:
    def __init__(self, base_url, member_id, through_turn, external_runtimes=None):
        self.turns_url = f"{base_url.rstrip('/')}/agent-store/v1/conversations/{member_id}/turns"
        self.member_id = member_id
        self.through_turn = through_turn
        self.pending = None
        self.lock = Lock()
        self.external_runtimes = external_runtimes or {}

    def read_window(self):
        if self.through_turn == 0:
            return []
        _, body = request(f"{self.turns_url}?limit={WINDOW_SIZE}&throughTurn={self.through_turn}")
        return body["turns"]

    def state(self):
        with self.lock:
            return {
                "memberId": str(self.member_id),
                "throughTurn": self.through_turn,
                "turns": self.read_window(),
                "runtimes": [
                    {"id": name, "label": label,
                     "enabled": name == "nanobot" or name in self.external_runtimes}
                    for name, label in RUNTIME_NAMES.items()
                ],
            }

    def append(self, message, through_turn, runtime="nanobot"):
        with self.lock:
            if through_turn != self.through_turn:
                raise RequestError(HTTPStatus.CONFLICT, "Chat changed. Reload history and try again.")
            if runtime != "nanobot" and runtime not in self.external_runtimes:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
            if self.pending:
                if (message, runtime) != self.pending[:2]:
                    raise RequestError(HTTPStatus.CONFLICT, "Retry the previous message with the same runtime.")
            else:
                history = self.read_window()
                if runtime == "nanobot":
                    event_id, payload = asyncio.run(run_nanobot(message, history))
                else:
                    run_turn, executable = self.external_runtimes[runtime]
                    try:
                        event_id, payload = run_turn(message, history, executable)
                    except (OSError, RuntimeError, SubprocessError, ValueError) as error:
                        label = RUNTIME_NAMES[runtime]
                        raise RequestError(HTTPStatus.BAD_GATEWAY, f"{label} could not complete the turn.") from error
                self.pending = (message, runtime, {
                    "eventId": event_id,
                    "turnNumber": self.through_turn + 1,
                    "payload": {**payload, "runtime": runtime},
                })
            event = self.pending[2]
            status, ack = request(self.turns_url, body=event)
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
                    if not isinstance(message, str) or not 1 <= len(message.strip()) <= MAX_MESSAGE:
                        raise ValueError("invalid message")
                    if type(through_turn) is not int or through_turn < 0:
                        raise ValueError("invalid turn number")
                except (ValueError, UnicodeError):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a message of 1–2,000 characters.") from None
                if not isinstance(runtime, str) or runtime not in RUNTIME_NAMES:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
                if message.lstrip().startswith("/"):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a chat message without a slash command.")
                self.json_reply(HTTPStatus.ACCEPTED, conversation.append(message.strip(), through_turn, runtime))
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
    conversation = Conversation(args.base_url, args.member_id, args.through_turn,
                                configure_runtimes(parser, args.runtime))
    with ThreadingHTTPServer(("127.0.0.1", args.port), create_handler(conversation)) as server:
        print(f"Open http://127.0.0.1:{server.server_port} (member {args.member_id})", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
