#!/usr/bin/env python3
"""Verify stable durable display pagination without Redis or private state dependencies."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from conversation_tail import ConversationTailContract, MEMBER, NATIVE_SECRET, event, view
from kafka_relay import eventually
from session_checkpoint import FORMAT, RUNTIME


MAX_PAGE_BYTES = 1024 * 1024
PEER = MEMBER + 1
GAP = MEMBER + 2
LARGE = MEMBER + 3
OVERSIZED = MEMBER + 4
COLD_ONLY_ENV = ("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI", "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED",
                 "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE", "ACTIONBASE_AGENT_STORE_APPLY_TOKEN",
                 "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN")


class HistoryContract(ConversationTailContract):
    def page(self, member=MEMBER, status=200, *, suffix=None, **params):
        query = suffix if suffix is not None else urlencode(params)
        request = Request(f"{self.base_url}/agent-store/v1/conversations/{member}/history?{query}")
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, (response.status, status, response.read(1024))
            assert response.headers["Cache-Control"] == "no-store"
            if status == 503:
                assert response.headers["Retry-After"] == "1"
            raw = response.read(MAX_PAGE_BYTES + 1)
        assert len(raw) <= MAX_PAGE_BYTES
        assert NATIVE_SECRET.encode() not in raw
        return json.loads(raw)

    def seed(self, rows=(), indexed=(), *, storage="slatedb"):
        source = Path(__file__).with_name("SeedConversation.java")
        lib = self.server.parent.parent / "lib"
        java = Path(os.environ["JAVA_HOME"]) / "bin" / "java" if "JAVA_HOME" in os.environ else "java"
        env = {**os.environ, **self.write_env}
        env["ACTIONBASE_AGENT_STORE_SLATE_PATH"] = (
            f"{os.getenv('ACTIONBASE_AGENT_STORE_SLATE_PATH', 'relay_contract')}/{self.run_id}"
        )
        env["ACTIONBASE_AGENT_STORE_REDIS_KEYSPACE"] = f"conversation-history-{self.run_id}"
        def envelopes(events):
            return [{"kind": "conversation", "memberId": member, **row} for member, row in events]
        fixture = {"hot": [], "cold": envelopes(rows)}
        if indexed:
            fixture["indexed"] = envelopes(indexed)
        with (self.logs / "seed-history.log").open("ab") as log:
            subprocess.run([str(java), "--enable-native-access=ALL-UNNAMED", "-cp", f"{lib}/*", str(source), storage],
                           input=json.dumps(fixture).encode(), env=env, check=True, timeout=60, stdout=log, stderr=log)

    @staticmethod
    def fixture():
        records = {number: event(number, RUNTIME if number == 3 else "other") for number in range(1, 22)}
        peer = {**event(1), "eventId": "other-member-turn"}

        def big(number, size):
            return {**event(number), "payload": {"content": "x" * size}}

        chunks = [big(number, 600 * 1024) for number in (1, 2)]
        legacy = [(MEMBER, records[1]), (MEMBER, records[2]), (PEER, peer),
                  (GAP, event(1)), (GAP, event(3)), *((LARGE, row) for row in chunks),
                  (OVERSIZED, big(1, MAX_PAGE_BYTES))]
        private = {"runtime": RUNTIME, "format": FORMAT,
                   "state": {"format": FORMAT, "private": NATIVE_SECRET}}
        return records, peer, chunks, legacy, private

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        records, peer, chunks, legacy, private = self.fixture()
        self.seed(legacy)
        # The caller's fixture may provision admission on its authority. The
        # isolated test server intentionally exercises ordinary Kafka ingestion.
        with patch.dict(os.environ):
            os.environ.pop("ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN", None)
            with self.process("history-seed", self.initial_group, extra_env=self.external):
                self.private("POST", 3, 202, token=self.session_token, body={**records[3], "checkpoint": private})
                for number in range(4, 21):
                    self.write(records[number], cached=True)
                assert self.page() == {"throughTurn": 2, "beforeTurn": None,
                                       "turns": [view(records[number]) for number in (1, 2)]}
                assert self.request("GET", f"/agent-store/v1/conversations/{MEMBER}/turns?limit=1&throughTurn=20") == (
                    200, {"turns": [view(records[20])]},
                )
                self.page(status=503, throughTurn=20)
                with self.worker(self.token, "history"):
                    eventually("first twenty rows are durable", lambda: self.committed(self.initial_group) == 18)
                    first = self.page(limit=4)
                    assert first == {"throughTurn": 20, "beforeTurn": 17,
                                     "turns": [view(records[number]) for number in range(17, 21)]}
                    self.write(records[21], cached=True)
                    eventually("newer than snapshot turn is durable", lambda: self.committed(self.initial_group) == 19)
                assert self.page(limit=1) == {"throughTurn": 21, "beforeTurn": 21, "turns": [view(records[21])]}

            for variable in COLD_ONLY_ENV:
                os.environ.pop(variable, None)
            with self.process("history-cold-no-redis"):
                self.verify_cold(records, peer, chunks, first)
        print("SlateDB history passed pinned pagination, legacy/indexed rows, hot-only exclusion, gaps, bytes, and cold restart.")

    def run_redis(self):
        records, peer, chunks, legacy, private = self.fixture()
        indexed = [(MEMBER, {**records[number], "checkpoint": private} if number == 3 else records[number])
                   for number in range(3, 21)]
        self.seed(legacy, indexed, storage="redis")
        config = {"ACTIONBASE_AGENT_STORE_STORAGE": "redis",
                  "ACTIONBASE_AGENT_STORE_REDIS_KEYSPACE": f"conversation-history-{self.run_id}",
                  "ACTIONBASE_AGENT_STORE_SESSION_TOKEN": self.session_token}
        with patch.dict(os.environ):
            for variable in COLD_ONLY_ENV:
                os.environ.pop(variable, None)
            with self.process("history-redis", extra_env=config):
                first = self.page(limit=4)
                assert first == {"throughTurn": 20, "beforeTurn": 17,
                                 "turns": [view(records[number]) for number in range(17, 21)]}
                self.page(status=503, throughTurn=21)
                self.seed(indexed=[(MEMBER, records[21])], storage="redis")
                assert self.page(limit=1) == {"throughTurn": 21, "beforeTurn": 21, "turns": [view(records[21])]}
            with self.process("history-redis-cold", extra_env=config):
                sidecar = self.private("GET", 3, 200, token=self.session_token, event_id=records[3]["eventId"])
                assert NATIVE_SECRET in json.dumps(sidecar)
                self.verify_cold(records, peer, chunks, first)
        print("Redis durable history passed pinned pagination, legacy/indexed rows, gaps, bytes, and cold restart without hot or Kafka.")

    def verify_cold(self, records, peer, chunks, first):
        assert self.page(limit=4, throughTurn=first["throughTurn"]) == first
        pages = [first["turns"]]
        cursor = first["beforeTurn"]
        while cursor is not None:
            older = self.page(limit=4, throughTurn=20, beforeTurn=cursor)
            assert older["throughTurn"] == 20
            assert older["turns"][-1]["turn"] == cursor - 1
            pages.append(older["turns"])
            cursor = older["beforeTurn"]
        assert [row for page in reversed(pages) for row in page] == [
            view(records[number]) for number in range(1, 21)
        ]
        default = self.page()
        assert default["throughTurn"] == 21 and default["beforeTurn"] == 6 and len(default["turns"]) == 16
        assert self.page(PEER) == {"throughTurn": 1, "beforeTurn": None, "turns": [view(peer)]}
        assert self.page(PEER, throughTurn=0) == {"throughTurn": 0, "beforeTurn": None, "turns": []}
        assert self.page(MEMBER + 5) == {"throughTurn": 0, "beforeTurn": None, "turns": []}
        self.page(GAP, status=503)
        assert self.page(LARGE, limit=2) == {"throughTurn": 2, "beforeTurn": 2, "turns": [view(chunks[1])]}
        assert self.page(LARGE, throughTurn=2, beforeTurn=2) == {
            "throughTurn": 2, "beforeTurn": None, "turns": [view(chunks[0])],
        }
        self.page(OVERSIZED, status=413)
        for invalid in ("limit=0", "limit=17", "limit=1&limit=2", "beforeTurn=2",
                        "throughTurn=2&beforeTurn=3", "throughTurn=2&beforeTurn=1",
                        "throughTurn=-1", "throughTurn=9223372036854775808", "cursor=other"):
            self.page(status=400, suffix=invalid)
        self.page(status=503, throughTurn=22)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage", choices=("slatedb", "redis"), default="slatedb")
    parser.add_argument("--kafka-bin", type=Path)
    parser.add_argument("--bootstrap", default=os.getenv("ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"))
    parser.add_argument("--port", type=int, default=29726)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    settings = ("ACTIONBASE_AGENT_STORE_REDIS_URI",) if args.storage == "redis" else (
        "ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI",
    )
    for setting in settings:
        if not os.getenv(setting):
            parser.error(f"set {setting} to the disposable test service")
    if args.storage == "slatedb" and args.kafka_bin is None:
        parser.error("--kafka-bin is required for the SlateDB/Kafka scenario")
    with tempfile.TemporaryDirectory(prefix="agent-store-conversation-history-") as directory:
        contract = HistoryContract(args.server.resolve(), args.kafka_bin, args.bootstrap, args.port, Path(directory))
        if args.storage == "redis":
            contract.run_redis()
        else:
            contract.run()


if __name__ == "__main__":
    main()
