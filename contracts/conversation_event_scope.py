#!/usr/bin/env python3
"""Verify member-scoped conversation event replay and legacy marker compatibility."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from conversation_write import MEMBER, WRITE_PATH
from external_worker_batch import ExternalWorkerBatchContract
from immutable_edge import expect
from kafka_relay import eventually


OTHER_MEMBER = MEMBER + 1
PAGING_MEMBER = MEMBER + 2
PAGING_PEER = MEMBER + 3
PAGING_TURN = 129
PAGED_LEGACY_ID = "past-the-first-legacy-page"
INDEX = "/graph/v3/databases/agent_store/tables/conversation_turns/edges/scan/by_turn"
LEGACY_ID = "shared-application-id-before-upgrade"
CURRENT_ID = "shared-application-id"


def turn(event_id, number, text):
    return {"eventId": event_id, "turnNumber": number, "payload": {"text": text}}


def envelope(member, event):
    return {"kind": "conversation", "memberId": member, **event}


LEGACY_PRIMARY = turn(LEGACY_ID, 1, "primary historical turn")
LEGACY_PEER = turn(LEGACY_ID, 1, "peer historical turn")
CURRENT_PRIMARY = turn(CURRENT_ID, 2, "primary current turn")
CURRENT_PEER = turn(CURRENT_ID, 2, "peer current turn")
UNCOMMITTED = turn("uncommitted", 3, "must not be persisted")


class ConversationEventScope(ExternalWorkerBatchContract):
    def graph_rows(self, member, expected, *, ranges=""):
        status, body = self.request("GET", f"{INDEX}?start={member}&direction=OUT{ranges}")
        expect(status, 200, "durable conversation graph read")
        observed = [(edge["target"], edge["properties"]["event_id"], json.loads(edge["properties"]["payload"]))
                    for edge in body["edges"]]
        expected_rows = [(row["turnNumber"], row["eventId"], row["payload"]) for row in expected]
        expect(observed, expected_rows, "member's exact durable graph rows")

    def committed_at(self, limit):
        eventually(f"worker commit to reach {limit}", lambda: self.committed(self.initial_group) == limit)

    def legacy_history(self):
        primary = [turn(f"legacy-primary-{number}", number, "old primary") for number in range(1, PAGING_TURN)]
        primary.append(turn(PAGED_LEGACY_ID, PAGING_TURN, "late legacy ID"))
        peer = [turn(f"legacy-peer-{number}", number, "old peer") for number in range(1, PAGING_TURN + 1)]
        return [(PAGING_MEMBER, primary), (PAGING_PEER, peer)]

    def seed_raw_history(self, history):
        # Store a mix of real old-format keys and managed graph rows. The old
        # worker later applies every envelope so each one has an original marker.
        source = Path(__file__).with_name("SeedConversation.java")
        lib = self.server.parent.parent / "lib"
        java = Path(os.environ["JAVA_HOME"]) / "bin" / "java" if "JAVA_HOME" in os.environ else "java"
        env = {**os.environ, **self.write_env}
        env["ACTIONBASE_AGENT_STORE_SLATE_PATH"] = (
            f"{os.getenv('ACTIONBASE_AGENT_STORE_SLATE_PATH', 'relay_contract')}/{self.run_id}"
        )
        raw = [envelope(member, row) for member, rows in history for row in rows if row["turnNumber"] % 3 == 0]
        with (self.logs / "seed-legacy-rows.log").open("wb") as output:
            subprocess.run([str(java), "--enable-native-access=ALL-UNNAMED", "-cp", f"{lib}/*", str(source)],
                           input=json.dumps({"hot": [], "cold": raw}).encode(),
                           env=env, check=True, timeout=60, stdout=output, stderr=output)

    def verify_legacy_paging(self, history):
        primary_rows, peer_rows = [rows for _, rows in history]
        exact = primary_rows[-1]
        mismatch = turn(PAGED_LEGACY_ID, PAGING_TURN + 1, "changed late event")
        self.apply_batch([envelope(PAGING_MEMBER, mismatch)], 503, self.token)
        self.apply_batch([envelope(PAGING_MEMBER, exact)], 204, self.token)
        peer = turn(PAGED_LEGACY_ID, PAGING_TURN + 1, "same ID in other member after paging")
        self.apply_batch([envelope(PAGING_PEER, peer)], 204, self.token)
        tail = f"&ranges=turn:gte:{PAGING_TURN - 1}"
        self.graph_rows(PAGING_MEMBER, primary_rows[-2:], ranges=tail)
        self.graph_rows(PAGING_PEER, [*peer_rows[-2:], peer], ranges=tail)

    def run(self, previous):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        if previous:
            server = self.server
            self.server = previous
            try:
                history = self.legacy_history()
                self.seed_raw_history(history)
                with self.process("pre-upgrade", self.initial_group, extra_env=self.external):
                    legacy_inputs = [envelope(member, row) for member, rows in history for row in rows]
                    for index in range(0, len(legacy_inputs), 64):
                        self.apply_batch(legacy_inputs[index:index + 64], 204, self.token)
                    self.write(LEGACY_PRIMARY, cached=True)
                    self.write(LEGACY_PEER, cached=True, member=OTHER_MEMBER)
                    with self.worker(self.token, "legacy-conflict") as (worker, _):
                        expect(worker.wait(timeout=45) != 0, True, "old worker stops on a global-marker conflict")
                    expect(self.committed(self.initial_group), 1, "old marker blocks the second member")
                    self.graph_rows(MEMBER, [LEGACY_PRIMARY])
                    self.graph_rows(OTHER_MEMBER, [])
                    for member in (MEMBER, OTHER_MEMBER):
                        self.cache("clear", member)
            finally:
                self.server = server

        with self.process("current-scope", self.initial_group, extra_env=self.external):
            if previous:
                self.verify_legacy_paging(history)
                legacy_conflict = turn(LEGACY_ID, 4, "same legacy ID must not become a different turn")
                self.apply_batch([envelope(MEMBER, UNCOMMITTED), envelope(MEMBER, legacy_conflict)], 503, self.token)
                self.graph_rows(MEMBER, [LEGACY_PRIMARY])
                self.graph_rows(OTHER_MEMBER, [])
            else:
                self.write(LEGACY_PRIMARY, cached=True)
                self.write(LEGACY_PEER, cached=True, member=OTHER_MEMBER)

            self.write(CURRENT_PRIMARY, cached=True)
            self.write(CURRENT_PEER, cached=True, member=OTHER_MEMBER)
            with self.worker(self.token, "scoped-batch", batch_size=16):
                self.committed_at(4)
            self.graph_rows(MEMBER, [LEGACY_PRIMARY, CURRENT_PRIMARY])
            self.graph_rows(OTHER_MEMBER, [LEGACY_PEER, CURRENT_PEER])
            expect(self.end_offset(), 4, "distinct members never re-publish")

            # Replay old and new rows after cold recovery. Any changed bytes in
            # the same scoped ID must abort an entire batch, even at a new turn.
            for member in (MEMBER, OTHER_MEMBER):
                self.cache("clear", member)

        with self.process("cold-scope", self.initial_group, extra_env=self.external):
            self.apply_batch([envelope(MEMBER, LEGACY_PRIMARY), envelope(OTHER_MEMBER, LEGACY_PEER),
                              envelope(MEMBER, CURRENT_PRIMARY), envelope(OTHER_MEMBER, CURRENT_PEER)], 204, self.token)
            for other in (turn(LEGACY_ID, 4, "different legacy payload"),
                          turn(CURRENT_ID, 4, "different scoped payload")):
                self.apply_batch([envelope(MEMBER, UNCOMMITTED), envelope(MEMBER, other)], 503, self.token)
            repeated = "same-ID-within-batch"
            self.apply_batch([envelope(MEMBER, turn(repeated, 3, "first")),
                              envelope(MEMBER, turn(repeated, 4, "second"))], 503, self.token)
            self.graph_rows(MEMBER, [LEGACY_PRIMARY, CURRENT_PRIMARY])
            self.graph_rows(OTHER_MEMBER, [LEGACY_PEER, CURRENT_PEER])
            for member, rows in ((MEMBER, [LEGACY_PRIMARY, CURRENT_PRIMARY]),
                                 (OTHER_MEMBER, [LEGACY_PEER, CURRENT_PEER])):
                path = WRITE_PATH.format(member) + "?limit=2&throughTurn=2"
                def visible():
                    status, body = self.request("GET", path)
                    if status == 503:
                        return False
                    expected = {"turns": [{"eventId": row["eventId"], "turn": row["turnNumber"],
                                           "payload": row["payload"]} for row in rows]}
                    expect((status, body), (200, expected), "member's public cold history")
                    return True
                eventually("public cold history", visible, timeout=5)
            expect(self.committed(self.initial_group), 4, "direct replay preserves Kafka offset")
        print(f"Conversation event scope contract passed for {self.topic}: shared IDs, restart and atomic conflicts")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18896)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--previous-server", type=Path, help="Optional real launcher using the old global marker")
    args = parser.parse_args()
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-conversation-event-scope-"))
    fixture = ConversationEventScope(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs)
    try:
        fixture.run(args.previous_server.resolve() if args.previous_server else None)
    except Exception:
        print(f"Conversation event scope logs: {logs}")
        raise


if __name__ == "__main__":
    main()
