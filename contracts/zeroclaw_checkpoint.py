#!/usr/bin/env python3
"""Verify private completed ZeroClaw snapshots through the durable Actionbase relay."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile

from conversation_write import MEMBER, WRITE_PATH
from immutable_edge import expect
from kafka_relay import eventually
from session_checkpoint import SessionCheckpointContract, TABLE, turn

RUNTIME = "zeroclaw"
FORMAT = "zeroclaw-0.9.0-snapshot-v1"
STATS = "demo__conversation_stats"
PRIVATE_MARKER = "fixture-zero-private"


def checkpoint(member):
    call_id = f"call_stats_{member}"
    history = [
        {"role": "user", "content": f"/help is literal\n{PRIVATE_MARKER}:{member}"},
        {"role": "assistant", "content": json.dumps({
            "content": None, "tool_calls": [
                {"id": call_id, "name": STATS, "arguments": '{"last_n":2}'},
            ],
        }, separators=(",", ":"))},
        {"role": "tool", "content": json.dumps({
            "attachments": [], "tool_call_id": call_id,
            "content": '{"turns": 1, "userMessages": 1, "assistantMessages": 1}',
        }, separators=(",", ":"))},
        {"role": "assistant", "content": "Counts recorded."},
    ]
    return {"runtime": RUNTIME, "format": FORMAT, "state": {
        "format": FORMAT, "version": 2, "history": history, "history_has_trim_breadcrumb": False,
    }}


class ZeroClawCheckpointContract(SessionCheckpointContract):
    def read_zeroclaw(self, code, **kwargs):
        return self.private("GET", 1, code, runtime=RUNTIME, format=FORMAT, **kwargs)

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        token = self.session_token
        display = turn(1, RUNTIME)
        snapshots = {member: checkpoint(member) for member in (MEMBER, MEMBER + 1)}
        candidate = {**display, "checkpoint": snapshots[MEMBER]}
        with self.process("zeroclaw-pending", self.initial_group, extra_env=self.external):
            self.private("POST", 1, 401, token=self.token, body=candidate)
            self.read_zeroclaw(401, token=self.token)
            expect(self.request("POST", WRITE_PATH.format(MEMBER), candidate)[0], 400,
                   "public endpoint rejects native state")
            self.private("POST", 1, 409, token=token, body={
                **candidate, "checkpoint": {**snapshots[MEMBER], "format": "zeroclaw-other"},
            })
            self.private("POST", 1, 400, token=token, body={**candidate, "payload": {"runtime": "openclaw"}})

            def malformed(update, status=400):
                other = deepcopy(candidate)
                update(other["checkpoint"]["state"])
                self.private("POST", 1, status, token=token, body=other)

            def carrier(index, change):
                def update(state):
                    frame = state["history"][index]
                    value = json.loads(frame["content"])
                    change(value)
                    frame["content"] = json.dumps(value)
                return update

            malformed(lambda state: state.update(version=1))
            malformed(lambda state: state.update(history_has_trim_breadcrumb=True))
            malformed(lambda state: state.update(sessionPath="/private/session.json"))
            malformed(lambda state: state["history"][0].update(role="system"))
            malformed(lambda state: state["history"].pop())
            malformed(carrier(1, lambda row: row.update(reasoning_content="private provider metadata")))
            malformed(carrier(2, lambda row: row.update(tool_call_id="unmatched")))
            malformed(carrier(2, lambda row: row.update(attachments=[{"path": "/private/file"}])))
            malformed(carrier(2, lambda row: row.update(content='{"turns":3,"userMessages":0,"assistantMessages":0}')))
            for patch in ({"name": "shell"}, {"arguments": '{"last_n":0}'},
                          {"arguments": '{"last_n":1,"last_n":2}'}, {"arguments": '{"last_n":1}{}'},
                          {"arguments": '{"api_key":"disallowed"}'}):
                malformed(carrier(1, lambda row: row["tool_calls"][0].update(patch)))
            malformed(lambda state: state["history"][3].update(content='{"tool_calls":[], "tool_calls":[{}]}'))
            malformed(lambda state: state["history"].extend(deepcopy(state["history"])), 400)
            malformed(lambda state: state["history"].extend([state["history"][3]] * 253), 413)
            malformed(lambda state: state["history"][0].update(content="x" * (128 * 1024)), 413)
            expect(self.end_offset(), 0, "invalid/authless writes publish nothing")

            for member, snapshot in snapshots.items():
                self.private("POST", 1, 202, member=member, token=token, body={**display, "checkpoint": snapshot})
                self.read_zeroclaw(503, member=member, token=token)
                expect(self.cache("inspect", member=member)["entries"][0]["event"],
                       {"kind": "conversation", "memberId": member, **display}, "Redis carries display only")
            self.read_zeroclaw(409, token=token, event_id="different-event")
            self.read_zeroclaw(409, token=token, member=MEMBER + 2)
            with self.worker(self.token, "zeroclaw-checkpoint"):
                eventually("both private snapshots durably applied", lambda: self.committed(self.initial_group) == 2)
            expect(self.end_offset(), 2, "one published record per accepted member")
            for member in snapshots:
                expect(self.cache("clear", member=member), 1, "clear isolated Redis stream")

        with self.process("zeroclaw-cold", self.initial_group, extra_env=self.external):
            for member, state in snapshots.items():
                data = self.read_zeroclaw(200, member=member, token=token)
                expect(data == {**state, "turnNumber": 1, "eventId": display["eventId"]},
                       True, "exact same-member native history after restart")
                self.expect_visible(member, [display])
            expect(self.request("GET", f"{TABLE}/edges/scan/by_turn?start={MEMBER}&direction=OUT")[0],
                   403, "generic graph cannot read private state")
        for log in (*self.logs.glob("*.log"), self.trace):
            if log.exists():
                expect(PRIVATE_MARKER in log.read_text(), False, "private native history stays out of trace and logs")
        print(f"ZeroClaw checkpoint transport passed on real storage. Evidence: {self.logs}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18908)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to its associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-zeroclaw-checkpoint-"))
    try:
        ZeroClawCheckpointContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs).run()
    except Exception:
        print(f"ZeroClaw checkpoint evidence: {logs}")
        raise


if __name__ == "__main__":
    main()
