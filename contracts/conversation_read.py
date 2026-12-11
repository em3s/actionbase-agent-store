#!/usr/bin/env python3
"""Verify conversation reads using isolated Redis and SlateDB fixtures."""

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from uuid import uuid4

from immutable_edge import Contract, expect


def event(member, turn, tag=None, message=None):
    event_id = tag if tag is not None else f"member-{member}-turn-{turn}"
    payload = {"message": message if message is not None else event_id}
    return {"eventId": event_id, "memberId": member, "turnNumber": turn, "payload": payload}


def rows(member, *turns):
    return [event(member, turn) for turn in turns]


FIXTURE = {
    "hot": [
        *rows(701, 3, 4, 5),
        *rows(702, 1, 2),
        *rows(704, 1),
        event(705, 1, tag="reused-id"),
        event(706, 1, message="hot payload"),
        *rows(707, 1),
    ],
    "cold": [
        *rows(701, 1, 2, 3),
        *rows(703, 1, 2),
        event(704, 1, tag="conflicting-id"),
        *rows(704, 2),
        event(705, 2, tag="reused-id"),
        *rows(706, 1, 2),
        *rows(708, 2),
    ],
}


class ConversationContract(Contract):
    def __init__(self, base_url):
        super().__init__(base_url, "", None)

    def turns_path(self, member, limit, through_turn):
        return f"/agent-store/v1/conversations/{member}/turns?limit={limit}&throughTurn={through_turn}"

    def read_turns(self, member, limit, through):
        url = self.base_url + self.turns_path(member, limit, through)
        try:
            response = urlopen(url, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response), response.headers

    def expect_turns(self, member, limit, through, expected_turns):
        expected = {
            "turns": [
                {"eventId": record["eventId"], "turn": record["turnNumber"], "payload": record["payload"]}
                for record in rows(member, *expected_turns)
            ],
        }
        # An initial read can exhaust the 50 ms SlateDB budget while loading
        # the table or block cache. Require successful exact coverage on a warm read.
        deadline = time.monotonic() + 5
        while True:
            status, body, _ = self.read_turns(member, limit, through)
            if status != 503 or time.monotonic() >= deadline:
                expect(status, 200, f"successful read for member {member}: {body}")
                expect(body, expected, f"member {member}, through turn {through}, limit {limit}")
                return
            time.sleep(0.1)

    def expect_unavailable(self, member, message):
        deadline = time.monotonic() + 5
        while True:
            status, body, headers = self.read_turns(member, 2, 2)
            expect(status, 503, f"unavailable read for member {member}")
            expect(headers.get("Retry-After"), "1", f"retry header for member {member}")
            if body.get("message") == message or time.monotonic() >= deadline:
                expect(body.get("message"), message, f"unavailable reason for member {member}")
                return
            time.sleep(0.1)

    def run(self):
        self.expect_turns(701, 5, 5, (1, 2, 3, 4, 5))
        self.expect_turns(701, 3, 5, (3, 4, 5))
        self.expect_turns(702, 5, 2, (1, 2))
        self.expect_turns(703, 2, 2, (1, 2))
        self.expect_turns(708, 1, 2, (2,))

        legacy = "/graph/v3/databases/agent_store/tables/conversation_turns/edges/scan/by_turn"
        query = f"{legacy}?start=701&direction=OUT"
        first = self.request("GET", f"{query}&limit=1")
        expect([edge["target"] for edge in first["edges"]], [1], "legacy row on managed graph")
        expect(first["hasNext"], True, "legacy graph pagination")
        page = self.request("GET", f"{query}&limit=2&offset={first['offset']}")
        expect([edge["target"] for edge in page["edges"]], [2, 3], "legacy cursor ordering")
        expect(page["hasNext"], False, "legacy graph terminal page")
        ranged = self.request("GET", f"{query}&ranges=turn:bt:2,3")
        expect([edge["target"] for edge in ranged["edges"]], [2, 3], "legacy turn range on managed graph")

        for member in (704, 705, 706):
            self.expect_unavailable(member, "Recent turns contain conflicting data")
        for member in (707, 709):
            self.expect_unavailable(member, "Recent turns are temporarily incomplete")

        for member, limit, through in (
            ("abc", 1, 1), (0, 1, 1), (2**63, 1, 1),
            (701, 0, 1), (701, 101, 1), (701, "bad", 1),
            (701, 1, 0), (701, 1, 2**63),
        ):
            self.request("GET", self.turns_path(member, limit, through), expected_status=400)

        self.request("GET", "/agent-store/v1/conversations/701/turns?limit=2", expected_status=400)
        self.request("GET", "/agent-store/v1/conversations/701/turns?throughTurn=2", expected_status=400)
        for extra_query in ("limit=4", "extra=1"):
            self.request("GET", f"{self.turns_path(701, 2, 2)}&{extra_query}", expected_status=400)


def fixture_environment(port):
    run_id = uuid4().hex[:12]
    env = os.environ.copy()
    for key in ("ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS", "ACTIONBASE_AGENT_STORE_KAFKA_TOPIC", "ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID"):
        env.pop(key, None)
    env.update(
        ACTIONBASE_AGENT_STORE_STORAGE="slatedb", ACTIONBASE_AGENT_STORE_HOST="127.0.0.1", ACTIONBASE_AGENT_STORE_PORT=str(port),
        ACTIONBASE_AGENT_STORE_SLATE_PATH=f"{env.get('ACTIONBASE_AGENT_STORE_SLATE_PATH', 'conversation_contract')}/{run_id}",
        ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX=f"{env.get('ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX', 'conversation_contract')}:{run_id}",
    )
    return env


def contract_run(server, port, env, logs):
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))

    distributions = server.parent.parent / "lib"
    seeder = Path(__file__).with_name("SeedConversation.java")
    java = Path(env["JAVA_HOME"]) / "bin" / "java" if "JAVA_HOME" in env else "java"
    with (logs / "seed.log").open("wb") as output:
        subprocess.run(
            [str(java), "--enable-native-access=ALL-UNNAMED", "--class-path", f"{distributions}/*", str(seeder)],
            input=json.dumps(FIXTURE).encode(), stdout=output, stderr=output,
            env=env, check=True, timeout=60,
        )

    with (logs / "server.log").open("wb") as output:
        process = subprocess.Popen([str(server)], env=env, stdout=output, stderr=output)
        try:
            contract = ConversationContract(f"http://127.0.0.1:{port}")
            deadline = time.monotonic() + 45
            while True:
                if process.poll() is not None:
                    raise AssertionError("Agent Store exited before readiness")
                try:
                    contract.request("GET", "/health")
                    break
                except (URLError, TimeoutError):
                    if time.monotonic() >= deadline:
                        raise AssertionError("timed out waiting for Agent Store readiness")
                    time.sleep(0.2)
            contract.run()
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18883)
    parser.add_argument(
        "--server", type=Path,
        default=Path(__file__).resolve().parents[1] / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store",
    )
    args = parser.parse_args()
    if not os.access(args.server, os.X_OK):
        parser.error(f"server launcher is not executable: {args.server}")
    for name in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(name):
            parser.error(f"set {name} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="actionbase-conversation-contract-"))
    env = fixture_environment(args.port)
    try:
        contract_run(args.server.resolve(), args.port, env, logs)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Conversation read contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Conversation read contract passed. SlateDB path: {env['ACTIONBASE_AGENT_STORE_SLATE_PATH']}. Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
