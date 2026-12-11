#!/usr/bin/env python3
"""Check the external Kafka worker against the authenticated durable apply API."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from conversation_write import ConversationWriteContract, MEMBER, TURNS, WRITE_PATH
from immutable_edge import expect
from kafka_relay import eventually

APPLY_PATH = "/agent-store/internal/v1/apply"
TURN = TURNS[0]
EVENT = {"kind": "conversation", "memberId": MEMBER, **TURN}
NEXT_TURN = TURNS[1]
OTHER_MEMBER = MEMBER + 1
OTHER_TURN = {"eventId": "other-member-turn-1", "turnNumber": 1, "payload": {"text": "isolated first turn"}}
HEAD_PATH = "/agent-store/v1/conversations/{}/head"
WORKSPACE_PATH = f"/agent-store/v1/workspaces/{MEMBER}"
OTHER_WORKSPACE_PATH = f"/agent-store/v1/workspaces/{OTHER_MEMBER}"
OTHER_FILES = {"MEMORY.md": "Other member workspace"}
EMPTY_WORKSPACE = {"revision": 0, "files": {}}
WORKSPACE_FILES = {
    "SOUL.md": "Keep answers concise.",
    "MEMORY.md": "Remember the launch date.",
    "USER.md": "Prefer Korean answers.",
    "IDENTITY.md": "Fixture assistant",
    "AGENTS.md": "Call the workspace tools.",
}


class ExternalWorkerContract(ConversationWriteContract):
    def __init__(self, server, kafka_bin, bootstrap, port, logs):
        super().__init__(server, kafka_bin, bootstrap, port, logs)
        self.token = token_urlsafe(32)
        self.external = {
            **self.write_env,
            "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE": "external",
            "ACTIONBASE_AGENT_STORE_APPLY_TOKEN": self.token,
        }

    def apply(self, status, token=None, *, path=APPLY_PATH, event=EVENT):
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        request = Request(
            self.base_url + path, data=json.dumps(event).encode(), method="POST", headers=headers,
        )
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, status, "internal apply status")
            if status == 204:
                expect(response.read(), b"", "durable apply acknowledgment")

    @contextmanager
    def worker(self, token, phase, *, apply_url=None, batch_size=None):
        env = {
            **os.environ,
            "ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS": self.bootstrap,
            "ACTIONBASE_AGENT_STORE_KAFKA_TOPIC": self.topic,
            "ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID": self.initial_group,
            "ACTIONBASE_AGENT_STORE_APPLY_URL": apply_url or self.base_url + APPLY_PATH,
            "ACTIONBASE_AGENT_STORE_APPLY_TOKEN": token,
        }
        batch_setting = "ACTIONBASE_AGENT_STORE_KAFKA_BATCH_SIZE"
        if batch_size is None:
            env.pop(batch_setting, None)
        else:
            env[batch_setting] = str(batch_size)
        path = self.logs / f"worker-{phase}.log"
        with path.open("wb") as log:
            process = subprocess.Popen([str(self.server), "worker"], env=env, stdout=log, stderr=log)
            try:
                yield process, path
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()

    def expect_visible(self, member, turns):
        path = f"{WRITE_PATH.format(member)}?limit={len(turns)}&throughTurn={turns[-1]['turnNumber']}"
        expected = {"turns": [
            {"eventId": turn["eventId"], "turn": turn["turnNumber"], "payload": turn["payload"]}
            for turn in turns
        ]}

        def visible():
            status, body = self.request("GET", path)
            if status == 503:
                return False
            expect(status, 200, f"conversation GET: {body}")
            expect(body, expected, f"persisted conversation for member {member}")
            return True

        eventually(f"the exact turns for member {member}", visible, timeout=5)

    def expect_missing(self, member):
        path = f"{WRITE_PATH.format(member)}?limit=1&throughTurn=1"
        status, body = self.request("GET", path)
        expect(status, 503, f"unavailable durable turn: {body}")
        expect(body.get("message"), "Recent turns are temporarily incomplete", "no durable rows")

    def expect_head(self, turn, member=MEMBER):
        expect(self.request("GET", HEAD_PATH.format(member)), (200, {"throughTurn": turn}),
               f"recoverable latest turn for member {member}")

    def expect_both_visible(self):
        self.expect_visible(MEMBER, [TURN, NEXT_TURN])
        self.expect_visible(OTHER_MEMBER, [OTHER_TURN])

    def expect_graph_turns(self, member, turns):
        path = "/graph/v3/databases/agent_store/tables/conversation_turns/edges/scan/by_turn"
        status, body = self.request("GET", f"{path}?start={member}&direction=OUT")
        expect(status, 200, f"managed graph conversation read: {body}")
        observed = [
            (item["version"], item["source"], item["target"], item["properties"]["turn"],
             item["properties"]["event_id"], json.loads(item["properties"]["payload"]))
            for item in body["edges"]
        ]
        expected = [
            (turn["turnNumber"], member, turn["turnNumber"], turn["turnNumber"], turn["eventId"], turn["payload"])
            for turn in turns
        ]
        expect(observed, expected, f"managed durable conversation rows for member {member}")

    def seed_workspace(self):
        expect(self.request("GET", WORKSPACE_PATH), (200, EMPTY_WORKSPACE), "new workspace")
        for invalid in ({"../SOUL.md": "escape"}, {"SOUL.md": "한" * 22_000}):
            status, _ = self.request("PUT", WORKSPACE_PATH, {"revision": 0, "files": invalid})
            expect(status, 400, "invalid workspace input")

        expect(self.request("GET", OTHER_WORKSPACE_PATH), (200, EMPTY_WORKSPACE), "other workspace is empty")
        with ThreadPoolExecutor(max_workers=3) as threads:
            writes = [
                threads.submit(self.request, "PUT", path, {"revision": 0, "files": files})
                for path, files in [(WORKSPACE_PATH, WORKSPACE_FILES)] * 2 + [(OTHER_WORKSPACE_PATH, OTHER_FILES)]
            ]
            replies = [write.result() for write in writes]
        expect(sorted(status for status, _ in replies[:2]), [200, 409], "one same-member workspace write")
        expect(replies[2], (200, {"revision": 1, "files": OTHER_FILES}), "independent workspace admission")
        expect(self.request("GET", WORKSPACE_PATH), (200, {"revision": 1, "files": WORKSPACE_FILES}),
               "canonical workspace snapshot")

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.process("without-worker", self.initial_group, extra_env=self.external):
            self.expect_head(0)
            self.expect_head(0, OTHER_MEMBER)
            self.seed_workspace()
            self.write(TURN, cached=True)
            self.write(OTHER_TURN, cached=True, member=OTHER_MEMBER)
            self.write(NEXT_TURN, cached=True)
            self.expect_ttl([TURN, NEXT_TURN], 3540)
            self.expect_both_visible()
            self.expect_graph_turns(MEMBER, [])
            self.expect_graph_turns(OTHER_MEMBER, [])
            expect(self.committed(self.initial_group), None, "external server has no embedded consumer")
            expect(self.end_offset(), 3, "three interleaved writes in the test partition")
            for member in (MEMBER, OTHER_MEMBER):
                expect(self.cache("clear", member), 1, f"clear Redis stream for member {member}")

        redis_prefix = self.write_env["ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX"]
        cold = {**self.external, "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX": redis_prefix + ":cold"}
        with self.process("cold-with-worker", self.initial_group, extra_env=cold):
            self.expect_missing(MEMBER)
            self.expect_missing(OTHER_MEMBER)
            self.expect_head(2)
            self.expect_head(1, OTHER_MEMBER)
            expect(self.cache("inspect")["ttl"], -2, "original Redis stream stays cleared")
            expect(self.request("GET", WORKSPACE_PATH), (200, {"revision": 1, "files": WORKSPACE_FILES}),
                   "workspace survives restart while the consumer is stopped")
            self.apply(401)
            wrong_token = token_urlsafe(32)
            self.apply(401, wrong_token)

            with self.worker(wrong_token, "unauthorized") as (process, path):
                if process.wait(timeout=45) == 0:
                    raise AssertionError("unauthorized worker must exit with a failure")
                if "HTTP 401" not in path.read_text():
                    raise AssertionError(f"worker did not report the unauthorized apply; see {path}")
            expect(self.health(), 200, "the server remains healthy after an unauthorized worker exits")
            expect(self.committed(self.initial_group), None, "unauthorized delivery is uncommitted")
            expect(self.end_offset(), 3, "failed apply cannot re-publish")
            self.expect_missing(MEMBER)
            self.expect_missing(OTHER_MEMBER)

            with self.worker(self.token, "retry") as (process, path):
                def committed():
                    if process.poll() is not None:
                        raise AssertionError(f"worker stopped before committing; see {path}")
                    return self.committed(self.initial_group) == 3

                eventually("same consumer group to apply and commit the original event", committed)
                self.expect_both_visible()
                self.expect_head(2)
                self.expect_head(1, OTHER_MEMBER)
                self.apply(204, self.token)
                self.expect_both_visible()
                self.expect_graph_turns(MEMBER, [TURN, NEXT_TURN])
                self.expect_graph_turns(OTHER_MEMBER, [OTHER_TURN])
                expect(self.end_offset(), 3, "worker and direct replay cannot re-publish")

        read_only = {
            **self.write_env,
            "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE": "embedded",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED": "false",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX": redis_prefix + ":restart",
        }
        with self.process("read-only-restart", extra_env=read_only):
            self.expect_both_visible()
            self.expect_graph_turns(MEMBER, [TURN, NEXT_TURN])
            self.expect_graph_turns(OTHER_MEMBER, [OTHER_TURN])
            self.expect_head(2)
            self.expect_head(1, OTHER_MEMBER)
            expect(self.request("GET", OTHER_WORKSPACE_PATH), (200, {"revision": 1, "files": OTHER_FILES}),
                   "other workspace survives restart without changes")
            expect(self.request("PUT", WORKSPACE_PATH, {"revision": 1, "files": {"MEMORY.md": "Updated"}}),
                   (200, {"revision": 2, "files": {"MEMORY.md": "Updated"}}), "replace the full workspace file set")
            fully_escaped = {name: chr(1) * 65_536 for name in WORKSPACE_FILES}
            status, snapshot = self.request("PUT", WORKSPACE_PATH, {"revision": 2, "files": fully_escaped})
            expect(status, 200, "accept all five files at the UTF-8 limit even when JSON-escaped")
            assert snapshot == {"revision": 3, "files": fully_escaped}, "workspace size-limit round trip"
            expect(self.committed(self.initial_group), 3, "committed next offset survives restart")
            expect(self.end_offset(), 3, "no Kafka re-publish after restart")

        with self.process("unavailable-head", self.initial_group, topic=self.topic + "-missing", extra_env=cold):
            status, _ = self.request("GET", HEAD_PATH.format(MEMBER))
            expect(status, 503, "unknown broker state cannot fall back to the durable cursor")

        print(
            f"External worker contract passed for {self.topic}: cached acknowledgment before worker, "
            "401 leaves no offset, same-group retry commits interleaved turns, isolated reads survive restart"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path, help="Kafka distribution bin directory")
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18886)
    parser.add_argument(
        "--server", type=Path,
        default=Path(__file__).resolve().parents[1]
        / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store",
    )
    args = parser.parse_args()
    if not os.access(args.server, os.X_OK):
        parser.error(f"server launcher is not executable: {args.server}")
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-external-worker-contract-"))
    contract = ExternalWorkerContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs)
    try:
        contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"External worker contract failed: {error}\nTopic: {contract.topic}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
