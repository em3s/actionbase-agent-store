#!/usr/bin/env python3
"""Verify OpenClaw native checkpoint validation, Kafka apply, and cold private reads."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import tempfile
from uuid import UUID

from conversation_write import MEMBER, WRITE_PATH
from immutable_edge import expect
from kafka_relay import eventually
from session_checkpoint import SECRET_STATE, SessionCheckpointContract, TABLE, turn

RUNTIME = "openclaw"
FORMAT = "openclaw-2026.12.7-snapshot-v1"
TIMESTAMP = "2026-12-11T00:00:00.000Z"


def snapshot(fact, *, compacted=False):
    state = {"format": FORMAT, "entries": [
        {"type": "session", "id": str(UUID(int=1)), "version": 4, "timestamp": TIMESTAMP, "cwd": "/workspace"},
    ]}
    usage = {"input": 4, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 5,
             "cost": dict.fromkeys(["input", "output", "cacheRead", "cacheWrite", "total"], 0)}

    def entry(kind, **fields):
        rows = state["entries"]
        rows.append({"type": kind, "id": str(UUID(int=len(rows) + 1)), "timestamp": TIMESTAMP,
                     "parentId": rows[-1]["id"] if len(rows) > 1 else None, **fields})

    def message(role, **fields):
        entry("message", message={"role": role, "timestamp": 42, **fields})

    assistant = {"api": "openai-completions", "provider": "local", "model": "demo-model", "usage": usage}
    entry("model_change", provider="local", modelId="demo-model")
    entry("thinking_level_change", thinkingLevel="off")
    message("user", content="Read the profile")
    message("assistant", **assistant, stopReason="toolUse", content=[
        {"type": "toolCall", "id": "fixture-call", "name": "demo__memory_get", "arguments": {"path": "USER.md"}},
    ])
    message("toolResult", toolCallId="fixture-call", toolName="demo__memory_get", isError=False,
            content=[{"type": "text", "text": fact}])
    message("assistant", **assistant, stopReason="stop", content=[{"type": "text", "text": "Profile read"}])
    if compacted:
        entry("compaction", summary="Earlier profile turn completed", firstKeptEntryId=state["entries"][-1]["id"],
              tokensBefore=12)
    return {"runtime": RUNTIME, "format": FORMAT, "state": state}


class OpenClawCheckpointContract(SessionCheckpointContract):
    def read_openclaw(self, code, **kwargs):
        return self.private("GET", 1, code, runtime=RUNTIME, format=FORMAT, **kwargs)

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        snapshots = {member: snapshot(f"{SECRET_STATE}:{member}", compacted=member != MEMBER)
                     for member in (MEMBER, MEMBER + 1)}
        display = turn(1, RUNTIME)
        candidate = {**display, "checkpoint": snapshots[MEMBER]}
        token = self.session_token
        with self.process("openclaw-pending", self.initial_group, extra_env=self.external):
            self.private("POST", 1, 401, token=self.token, body=candidate)
            self.read_openclaw(401, token=self.token)
            expect(self.request("POST", WRITE_PATH.format(MEMBER), candidate)[0], 400, "ordinary write cannot attach state")
            self.private("POST", 1, 409, token=token, body={
                **candidate, "checkpoint": {**snapshots[MEMBER], "format": "openclaw-2026.12.7-other"},
            })
            self.private("POST", 1, 400, token=token, body={**candidate, "payload": {"runtime": "picoclaw"}})

            invalid_mutations = (
                (0, {"cwd": "/private/local"}),
                (0, {"credentials": "unapproved"}),
                (3, {"parentId": str(UUID(int=123))}),
                (6, {"type": "custom"}),
            )
            for index, edit in invalid_mutations:
                bad = deepcopy(candidate)
                bad["checkpoint"]["state"]["entries"][index].update(edit)
                self.private("POST", 1, 400, token=token, body=bad)
            for edit in ({"arguments": {"path": "../../USER.md"}},
                         {"arguments": {"path": "USER.md", "apiKey": "unapproved"}},
                         {"name": "exec"}, {"type": "image"}):
                bad = deepcopy(candidate)
                bad["checkpoint"]["state"]["entries"][4]["message"]["content"][0].update(edit)
                self.private("POST", 1, 400, token=token, body=bad)
            bad = deepcopy(candidate)
            bad["checkpoint"]["state"]["entries"][5]["message"]["toolCallId"] = "other-call"
            self.private("POST", 1, 400, token=token, body=bad)
            bad = deepcopy(candidate)
            bad["checkpoint"]["state"]["entries"].pop()
            self.private("POST", 1, 400, token=token, body=bad)
            bad = {**display, "checkpoint": snapshot(SECRET_STATE + "x" * (128 * 1024))}
            self.private("POST", 1, 413, token=token, body=bad)
            bad = deepcopy(candidate)
            entries = bad["checkpoint"]["state"]["entries"]
            for index in range(250):
                entries.append({"type": "thinking_level_change", "id": str(UUID(int=index + 20)),
                                "timestamp": TIMESTAMP, "parentId": entries[-1]["id"], "thinkingLevel": "off"})
            self.private("POST", 1, 413, token=token, body=bad)
            expect(self.end_offset(), 0, "failed validation publishes nothing")

            for member, state in snapshots.items():
                self.private("POST", 1, 202, member=member, token=token, body={**display, "checkpoint": state})
                self.read_openclaw(503, member=member, token=token)
                expect(self.cache("inspect", member=member)["entries"][0]["event"],
                       {"kind": "conversation", "memberId": member, **display}, "Redis contains display only")
            self.read_openclaw(409, token=token, event_id="unexpected")
            self.read_openclaw(409, token=token, member=MEMBER + 2)
            with self.worker(self.token, "openclaw-checkpoint"):
                eventually("worker commits both snapshot and turn", lambda: self.committed(self.initial_group) == 2)
                expect(self.end_offset(), 2, "one Kafka event per member")
            for member in snapshots:
                expect(self.cache("clear", member=member), 1, "clear member's isolated Redis stream")

        with self.process("openclaw-cold", self.initial_group, extra_env=self.external):
            for member, state in snapshots.items():
                data = self.read_openclaw(200, member=member, token=token)
                expect(data == {**state, "turnNumber": 1, "eventId": display["eventId"]},
                       True, "exact member checkpoint after restart")
                self.expect_visible(member, [display])
            expect(self.request("GET", f"{TABLE}/edges/scan/by_turn?start={MEMBER}&direction=OUT")[0],
                   403, "generic graph cannot read private state")
        for log in (*self.logs.glob("*.log"), self.trace):
            if log.exists():
                expect(SECRET_STATE in log.read_text(), False, "private checkpoint state never reaches process logs")
        print(f"OpenClaw checkpoint transport passed on real storage. Evidence: {self.logs}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18906)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to its associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-openclaw-checkpoint-"))
    try:
        OpenClawCheckpointContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs).run()
    except Exception:
        print(f"OpenClaw checkpoint evidence: {logs}")
        raise


if __name__ == "__main__":
    main()
