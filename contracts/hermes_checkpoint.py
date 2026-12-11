#!/usr/bin/env python3
"""Verify private completed Hermes snapshots through the durable Actionbase relay."""

import argparse
from copy import deepcopy
import os
from pathlib import Path
import tempfile

from conversation_write import MEMBER, WRITE_PATH
from immutable_edge import expect
from kafka_relay import eventually
from session_checkpoint import SECRET_STATE, SessionCheckpointContract, TABLE, turn

RUNTIME = "hermes"
FORMAT = "hermes-1.0.0-snapshot-v1"
STATS = "conversation_stats"


def checkpoint(member):
    timestamp = 1796947200.125
    messages = [
        {"role": "user", "content": "Read the conversation counts."},
        {"role": "assistant", "content": "", "finish_reason": "tool_calls", "tool_calls": [
            {"id": "call_stats", "type": "function", "function": {"name": STATS, "arguments": '{"last_n":1}'}},
        ]},
        {"role": "tool", "name": STATS, "tool_name": STATS, "tool_call_id": "call_stats",
         "content": f"{SECRET_STATE}:{member}"},
        {"role": "assistant", "content": "Count recorded.", "finish_reason": "stop"},
    ]
    return {"runtime": RUNTIME, "format": FORMAT, "state": {"format": FORMAT, "sessionId": "20261211_090000_ab12cd",
            "messages": [{**message, "timestamp": timestamp} for message in messages]}}


class HermesCheckpointContract(SessionCheckpointContract):
    def read_hermes(self, code, **kwargs):
        return self.private("GET", 1, code, runtime=RUNTIME, format=FORMAT, **kwargs)

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        token = self.session_token
        display = turn(1, RUNTIME)
        snapshots = {member: checkpoint(member) for member in (MEMBER, MEMBER + 1)}
        candidate = {**display, "checkpoint": snapshots[MEMBER]}
        with self.process("hermes-pending", self.initial_group, extra_env=self.external):
            self.private("POST", 1, 401, token=self.token, body=candidate)
            self.read_hermes(401, token=self.token)
            expect(self.request("POST", WRITE_PATH.format(MEMBER), candidate)[0], 400,
                   "public endpoint rejects native state")
            self.private("POST", 1, 409, token=token, body={
                **candidate, "checkpoint": {**snapshots[MEMBER], "format": "hermes-other"},
            })
            self.private("POST", 1, 400, token=token, body={**candidate, "payload": {"runtime": "openclaw"}})

            def malformed(update, status=400):
                other = deepcopy(candidate)
                update(other["checkpoint"]["state"])
                self.private("POST", 1, status, token=token, body=other)

            malformed(lambda state: state.update(sessionId="../private/session"))
            malformed(lambda state: state.update(databasePath="/private/session.db"))
            malformed(lambda state: state["messages"][0].update(role="system"))
            malformed(lambda state: state["messages"][1].update(content=None))
            malformed(lambda state: state["messages"][2].update(tool_call_id="unmatched"))
            malformed(lambda state: state["messages"][3].update(timestamp=-1))
            malformed(lambda state: state["messages"][3].update(reasoning="private metadata"))
            malformed(lambda state: state["messages"].pop())
            for patch in ({"name": "shell"}, {"arguments": '{"last_n":0}'},
                          {"arguments": '{"last_n":1,"last_n":2}'}, {"arguments": '{"last_n":1}{}'},
                          {"arguments": '{"api_key":"disallowed"}'}):
                malformed(lambda state: state["messages"][1]["tool_calls"][0]["function"].update(patch))
            malformed(lambda state: state["messages"].extend([state["messages"][3]] * 253), 413)
            malformed(lambda state: state["messages"][0].update(content="x" * (128 * 1024)), 413)
            expect(self.end_offset(), 0, "invalid/authless writes publish nothing")

            for member, snapshot in snapshots.items():
                self.private("POST", 1, 202, member=member, token=token, body={**display, "checkpoint": snapshot})
                self.read_hermes(503, member=member, token=token)
                expect(self.cache("inspect", member=member)["entries"][0]["event"],
                       {"kind": "conversation", "memberId": member, **display}, "Redis carries display only")
            self.read_hermes(409, token=token, event_id="different-event")
            self.read_hermes(409, token=token, member=MEMBER + 2)
            with self.worker(self.token, "hermes-checkpoint"):
                eventually("both private snapshots durably applied", lambda: self.committed(self.initial_group) == 2)
            expect(self.end_offset(), 2, "one published record per accepted member")
            for member in snapshots:
                expect(self.cache("clear", member=member), 1, "clear isolated Redis stream")

        with self.process("hermes-cold", self.initial_group, extra_env=self.external):
            for member, state in snapshots.items():
                data = self.read_hermes(200, member=member, token=token)
                expect(data == {**state, "turnNumber": 1, "eventId": display["eventId"]},
                       True, "exact same-member native history after restart")
                self.expect_visible(member, [display])
            expect(self.request("GET", f"{TABLE}/edges/scan/by_turn?start={MEMBER}&direction=OUT")[0],
                   403, "generic graph cannot read private state")
        for log in (*self.logs.glob("*.log"), self.trace):
            if log.exists():
                expect(SECRET_STATE in log.read_text(), False, "private native history stays out of trace and logs")
        print(f"Hermes checkpoint transport passed on real storage. Evidence: {self.logs}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18907)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to its associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-hermes-checkpoint-"))
    try:
        HermesCheckpointContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs).run()
    except Exception:
        print(f"Hermes checkpoint evidence: {logs}")
        raise


if __name__ == "__main__":
    main()
