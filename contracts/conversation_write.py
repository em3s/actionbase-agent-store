#!/usr/bin/env python3
"""Verify POST Kafka acknowledgments, the Redis window, and SlateDB replay."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from immutable_edge import expect
from kafka_relay import RelayContract, eventually

MEMBER = 4242
FAILED_MEMBER = 4243
WRITE_PATH = "/agent-store/v1/conversations/{}/turns"
TURNS = [
    {"eventId": f"conversation-event-{turn}", "turnNumber": turn, "payload": {"text": f"turn {turn}"}}
    for turn in range(1, 4)
]


class ConversationWriteContract(RelayContract):
    def __init__(self, server, kafka_bin, bootstrap, port, logs):
        super().__init__(server, kafka_bin, bootstrap, port, logs)
        self.write_env = {
            "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED": "true",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX": f"conversation_write_contract:{self.run_id}",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_MAX_TURNS": "2",
        }

    def cache(self, action, member=MEMBER):
        libs = self.server.parent.parent / "lib"
        source = Path(__file__).with_name("InspectConversationCache.java")
        java = Path(os.environ["JAVA_HOME"]) / "bin" / "java" if "JAVA_HOME" in os.environ else "java"
        result = subprocess.run(
            [str(java), "--class-path", f"{libs}/*", str(source), action, str(member)],
            env={**os.environ, **self.write_env}, capture_output=True, text=True, timeout=15,
        )
        if result.returncode:
            raise AssertionError(f"Redis cache fixture failed ({action}): {result.stderr}")
        return json.loads(result.stdout)

    def request(self, method, path, body=None):
        headers = {"Content-Type": "application/json"} if body is not None else {}
        data = json.dumps(body).encode() if body is not None else None
        request = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            response = urlopen(request, timeout=20)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def write(self, turn, cached, member=MEMBER):
        status, body = self.request("POST", WRITE_PATH.format(member), turn)
        expect(status, 202, f"POST {turn['eventId']} response status: {body}")
        expect(body, {"eventId": turn["eventId"], "cached": cached}, "POST cache acknowledgment")

    def read(self):
        path = f"{WRITE_PATH.format(MEMBER)}?limit=3&throughTurn=3"
        expected = {
            "turns": [
                {"eventId": turn["eventId"], "turn": turn["turnNumber"], "payload": turn["payload"]}
                for turn in TURNS
            ]
        }

        def visible():
            status, body = self.request("GET", path)
            if status == 503:
                return False
            expect(status, 200, f"conversation GET status: {body}")
            expect(body, expected, "exact stored conversation window")
            return True

        eventually("a complete conversation window", visible, timeout=5)

    def cached_turns(self, expected):
        cache = self.cache("inspect")
        expect([entry["id"] for entry in cache["entries"]],
               [f"{turn['turnNumber']}-1" for turn in expected], "ordered retained stream IDs")
        for entry, turn in zip(cache["entries"], expected):
            event = entry["event"]
            expect({name: event[name] for name in turn}, turn, "Redis cached event payload")
            expect(event["memberId"], MEMBER, "Redis cached event member mapper")
        return cache["ttl"]

    def expect_ttl(self, expected, lower_bound):
        observed = self.cached_turns(expected)
        if not lower_bound <= observed <= 3600:
            raise AssertionError(f"expected a one-hour Redis TTL, got {observed}")

    def kafka_records(self, turns):
        output = self.kafka(
            "console-consumer", "--topic", self.topic, "--from-beginning",
            "--max-messages", str(len(turns)), "--timeout-ms", "10000",
            "--property", "print.key=true", "--property", "key.separator=|",
        )
        records = []
        for line in output.splitlines():
            key, value = line.split("|", 1)
            records.append((key, json.loads(value)))
        expect(
            records,
            [(str(MEMBER), {"kind": "conversation", "memberId": MEMBER, **turn}) for turn in turns],
            "Kafka keys and canonical conversation envelopes",
        )

    def verify_no_ack(self):
        missing_topic = f"{self.topic}-missing"
        with self.process(
            "missing-topic", f"{self.topic}-missing-group", topic=missing_topic, extra_env=self.write_env,
        ):
            started = time.monotonic()
            status, body = self.request("POST", WRITE_PATH.format(FAILED_MEMBER), TURNS[0])
            expect(status, 503, f"unacknowledged Kafka write: {body}")
            if time.monotonic() - started > 15:
                raise AssertionError("Kafka acknowledgment timeout exceeded the contract limit")
            expect(self.cache("inspect", FAILED_MEMBER), {"ttl": -2, "entries": []},
                   "unacknowledged write must leave Redis untouched")
        topics = self.kafka("topics", "--list")
        expect(missing_topic in topics.splitlines(), False, "failure topic was never created")

    def run(self):
        self.verify_no_ack()
        self.kafka(
            "topics", "--create", "--topic", self.topic, "--partitions", "1",
            "--replication-factor", "1",
        )
        with self.process("conversation-write", self.initial_group, extra_env=self.write_env):
            self.write(TURNS[0], cached=True)
            self.expect_ttl(TURNS[:1], 3540)
            expect(self.cache("age"), 1, "simulate idle Redis stream approaching expiry")
            for turn in TURNS[1:]:
                self.write(turn, cached=True)
            self.expect_ttl(TURNS[1:], 3540)

            expect(self.cache("age"), 1, "shorten TTL before duplicate retries")
            self.write(TURNS[2], cached=True)
            self.write(TURNS[0], cached=False)
            ttl = self.cached_turns(TURNS[1:])
            if not 90 <= ttl <= 120:
                raise AssertionError(f"duplicate retries must not extend TTL, got {ttl}")

            eventually("five durable conversation commits", lambda: self.committed(self.initial_group) == 5)
            expect(self.end_offset(), 5, "initial input topic end offset")
            self.kafka_records([*TURNS, TURNS[2], TURNS[0]])
            self.read()
            expect(self.cache("clear"), 1, "clear only this test's Redis stream")
            self.read()

        read_only_env = {**self.write_env, "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED": "false"}
        with self.process("conversation-restart", extra_env=read_only_env):
            self.read()
            expect(self.cache("inspect"), {"ttl": -2, "entries": []}, "restart must read only SlateDB")

        with self.process("conversation-replay", self.replay_group, extra_env=self.write_env):
            eventually("five replay commits", lambda: self.committed(self.replay_group) == 5)
            expect(self.end_offset(), 5, "replaying did not publish extra Kafka records")
            expect(self.cache("inspect"), {"ttl": -2, "entries": []}, "relay replay never rewrites Redis")
            self.read()

            self.write(TURNS[2], cached=True)
            eventually("post-replay duplicate commit", lambda: self.committed(self.replay_group) == 6)
            conflict = {**TURNS[2], "payload": {"text": "incompatible reuse of the same event ID"}}
            status, body = self.request("POST", WRITE_PATH.format(MEMBER), conflict)
            expect(status, 503, f"conflicting retained event rejection: {body}")
            eventually("fail-stop readiness on conflicting replay", lambda: self.health() == 503)
            expect(self.committed(self.replay_group), 6, "conflicting event not committed")
            expect(self.end_offset(), 7, "only client writes were sent to the Kafka topic")
            self.cached_turns(TURNS[2:])
            self.read()

        print(
            f"Conversation write contract passed for {self.topic}: Redis cap and TTL, Kafka ack failure, "
            "SlateDB restart and replay, conflicting duplicate offset uncommitted"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path, help="Kafka distribution bin directory")
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18884)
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
    logs = Path(tempfile.mkdtemp(prefix="actionbase-conversation-write-contract-"))
    contract = ConversationWriteContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs)
    try:
        contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Conversation write contract failed: {error}\nTopic: {contract.topic}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
