#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Exercise native OpenClaw managed memory and bound scope after a cold restart."""

import argparse
import json
import os
from pathlib import Path
import re
from secrets import randbits, token_hex
from socket import create_connection
from tempfile import TemporaryDirectory
from threading import Lock
from time import monotonic
from urllib.parse import urlsplit

from owner_agents import Contract, NAMES, call, completion, eventually, model_fixture, route, tool_call, unused_actionbase

from claw_adapters.openclaw_memory import NATIVE_NAMES
from openclaw_checkpoint import OpenClawCheckpointTransport
from openclaw_snapshot import validate_snapshot
from repository import ActionbaseRepository
from postgres_repository import PostgresRepository


STEPS = ("create", "edit", "recall", "reject")
MODEL_TOOLS = {"demo__conversation_stats", "memory_get", "write", "edit"}
OPERATIONS = ("write", "edit", "memory_get", "edit")


def redis_observe(member, operation):
    """Read or delete one random member stream inside an explicit fixture namespace."""
    uri = urlsplit(os.environ["ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"])
    if (uri.scheme != "redis" or uri.hostname != "127.0.0.1" or uri.username is not None
            or uri.path not in ("", "/0") or uri.query or uri.fragment):
        raise ValueError("Use a disposable, unauthenticated loopback Redis fixture.")
    prefix = os.environ["ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX"]
    if not re.fullmatch(r"[A-Za-z0-9:_-]{8,128}", prefix) or prefix == "actionbase-agent-store:turns":
        raise ValueError("Configure an isolated Redis conversation prefix for the contract.")
    if operation not in ("XLEN", "DEL") or type(member) is not int or not 1 <= member < 2**63:
        raise ValueError("Invalid fixture operation or member.")
    key = f"{prefix}:member:{member}".encode("ascii")
    command = operation.encode("ascii")
    with create_connection((uri.hostname, uri.port or 6379), timeout=3) as connection:
        connection.sendall(b"*2\r\n$" + str(len(command)).encode("ascii") + b"\r\n" + command +
                           b"\r\n$" + str(len(key)).encode("ascii") + b"\r\n" + key + b"\r\n")
        with connection.makefile("rb") as reply:
            value = reply.readline(128)
    assert re.fullmatch(rb":[0-9]+\r\n", value), "Unexpected Redis fixture reply."
    return int(value[1:-2])


class OpenClawMemory(Contract):
    def repository(self, member):
        if self.backend == "postgres":
            return PostgresRepository(self.dsn, member, checkpoints_runtime="openclaw", admission=True)
        transport = OpenClawCheckpointTransport(self.args.actionbase_url, member, self.session_token)
        return ActionbaseRepository(self.args.actionbase_url, member, checkpoints=transport)

    def settings(self, bindings, origin, provider, tag):
        command, env = super().settings(bindings, origin, provider, tag)
        for index in range(1, len(command)):
            if command[index - 1] == "--service-agent":
                command[index] = command[index].removesuffix(":nanobot") + ":openclaw"
        for scope in bindings:
            command.extend(("--service-openclaw-memory", scope))
        command.extend(("--runtime", f"openclaw={self.args.runner}"))
        return command, env

    @staticmethod
    def prompt(scope, index):
        return f"Perform the synthetic {STEPS[index]} in {scope}."

    @staticmethod
    def answer(index):
        return f"Synthetic {STEPS[index]} completed."

    def send(self, scope, index):
        request_id = self.identities[index]
        body = {"requestId": request_id, "throughTurn": index, "message": self.prompt(scope, index)}
        token = self.tokens[scope]
        execute = route(scope, "execute")
        receipt = route(scope, f"turns/{request_id}?turn={index + 1}")
        status, result = call(self.args.port, "POST", execute, token, body)

        def accepted():
            nonlocal result, status
            if status == 503:
                status, result = call(self.args.port, "GET", receipt, token)
            assert status in (200, 503), (status, result)
            return status == 200

        eventually("verified OpenClaw outcome becomes durable", accepted)
        assert result["runtime"] == "openclaw" and result["status"] == "accepted"
        assert result["requestId"] == request_id and result["turn"] == index + 1
        assert result["messages"] == [{"role": "user", "content": self.prompt(scope, index)},
                                     {"role": "assistant", "content": self.answer(index)}]
        assert set(result) == {"status", "requestId", "turn", "eventId", "runtime", "messages"}
        assert call(self.args.port, "GET", receipt, token) == (200, result)
        assert call(self.args.port, "POST", execute, token, body) == (200, result)
        return result

    def layout(self, shared, origin):
        root = randbits(60) + 1
        members = {scope: root + index for index, scope in enumerate(NAMES)}
        repos = {scope: self.repository(member) for scope, member in members.items()}
        saved = {scope: [] for scope in NAMES}
        markers = {scope: f"synthetic-{scope.split('/')[1]}-{token_hex(3)}" for scope in NAMES}
        lock = Lock()
        finals = {}
        layout = "shared" if shared else "standalone"

        def arguments(scope, index):
            marker = markers[scope]
            return (
                {"path": "MEMORY.md", "content": f"Managed notes.\n{marker}: violet.\n"},
                {"path": "MEMORY.md", "edits": [{"oldText": "violet", "newText": "café"}]},
                {"path": "MEMORY.md", "from": 2, "lines": 1},
                {"path": "MEMORY.md", "edits": [{"oldText": "absent exact text", "newText": "must not appear"}]},
            )[index]

        def respond(request):
            rows = request["messages"]
            users = [row["content"] for row in rows if row["role"] == "user"]
            index = len(users) - 1
            scope, = (scope for scope in NAMES if users == [self.prompt(scope, turn) for turn in range(index + 1)])
            foreign = next(key for key in NAMES if key != scope)
            assert markers[foreign] not in json.dumps(rows)
            calls = [call for row in rows if row["role"] == "assistant" for call in row.get("tool_calls") or ()]
            results = [row for row in rows if row["role"] == "tool"]
            offered = {tool["function"]["name"] for tool in request.get("tools") or ()}
            assert len(calls) == len(results)
            pairs = list(zip(calls, results, strict=True))
            with lock:
                assert len(saved[scope]) == index and pairs[:index] == saved[scope]
                if len(pairs) == index:
                    assert offered == MODEL_TOOLS
                    return tool_call(f"fixture_resident_{index}", OPERATIONS[index], arguments(scope, index))
                assert len(pairs) == index + 1 and not offered
                call_frame, result_frame = pairs[-1]
                assert call_frame["id"] == result_frame["tool_call_id"]
                assert call_frame["function"]["name"] == NATIVE_NAMES[OPERATIONS[index]]
                assert json.loads(call_frame["function"]["arguments"]) == arguments(scope, index)
                result = json.loads(result_frame["content"])
                if isinstance(result, dict) and isinstance(result.get("content"), list):
                    result = result["content"]
                if isinstance(result, list):
                    assert len(result) == 1 and result[0]["type"] == "text"
                    result = json.loads(result[0]["text"])
                assert result["success"] is (index != 3)
                if index == 0:
                    size = len(arguments(scope, 0)["content"].encode("utf-8"))
                    assert result["text"] == f"Successfully wrote {size} bytes to MEMORY.md"
                elif index == 1:
                    assert result["text"] == "Successfully replaced 1 block(s) in MEMORY.md."
                elif index == 2:
                    assert result == {"success": True, "status": "ok", "path": "MEMORY.md", "from": 2,
                                      "lines": 1, "text": f"{markers[scope]}: café."}
                saved[scope].append((call_frame, result_frame))
            return completion(self.answer(index))

        with model_fixture(respond) as (provider, requests):
            for group in ([NAMES] if shared else [(scope,) for scope in NAMES]):
                bindings = {scope: members[scope] for scope in group}
                tag = f"{layout}-{group[0].split('/')[-1]}"
                with self.service(bindings, origin, provider, tag + "-initial"):
                    for scope in group:
                        repo = repos[scope]
                        seed = {"USER.md": f"Scoped profile {markers[scope]}."}
                        assert repo.replace_workspace({"revision": 0, "files": seed})["revision"] == 1
                        first = self.send(scope, 0)
                        original = arguments(scope, 0)["content"]
                        assert repo.read_workspace() == {"revision": 2, "files": seed | {"MEMORY.md": original}}
                        second = self.send(scope, 1)
                        updated = original.replace("violet", "café")
                        finals[scope] = {"revision": 3, "files": seed | {"MEMORY.md": updated}}
                        assert repo.read_workspace() == finals[scope]
                        for receipt in (first, second):
                            assert markers[scope] not in json.dumps(receipt)
                if self.backend == "actionbase":
                    for scope in group:
                        member = bindings[scope]
                        assert redis_observe(member, "XLEN") == 2
                        assert redis_observe(member, "DEL") == 1 and redis_observe(member, "XLEN") == 0

                with self.service(bindings, origin, provider, tag + "-cold"):
                    for scope in group:
                        peer = next(name for name in NAMES if name != scope)
                        invalid = {"requestId": self.identities[2], "throughTurn": 2, "message": self.prompt(scope, 2)}
                        assert call(self.args.port, "POST", route(scope, "execute"), self.tokens[peer], invalid)[0] == 401
                        self.send(scope, 2)
                        receipt = self.send(scope, 3)
                        repo = repos[scope]
                        assert repo.head() == 4 and repo.read_workspace() == finals[scope]
                        checkpoint = repo.checkpoints._read_state(4, receipt["eventId"], monotonic() + 20)
                        validate_snapshot(checkpoint)
                        results = [(entry["message"]["toolCallId"],
                                    "\n".join(block["text"] for block in entry["message"]["content"]))
                                   for entry in checkpoint["entries"]
                                   if entry.get("message", {}).get("role") == "toolResult"]
                        assert results == [(tool["tool_call_id"], tool["content"]) for _, tool in saved[scope]]
                        assert markers[peer] not in json.dumps(checkpoint)
        assert len(requests) == 16 and all(len(pairs) == 4 for pairs in saved.values())
        print(f"{self.backend}/{layout}: exact native write and edit, cold tool history/recall, failed edit unmodified.")

    def run(self):
        with unused_actionbase() as (poisoned, unexpected):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poisoned
            for layout in self.args.layouts:
                self.layout(layout == "shared", origin)
            assert not unexpected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--layout", choices=("standalone", "shared", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29726)
    parser.add_argument("--runner", type=Path, required=True)
    args = parser.parse_args()
    args.runner = args.runner.resolve(strict=True)
    args.layouts = ("standalone", "shared") if args.layout == "both" else (args.layout,)
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="openclaw-memory-service-") as directory:
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            OpenClawMemory(args, backend, logs, tuple(token_hex(16) for _ in STEPS)).run()


if __name__ == "__main__":
    main()
