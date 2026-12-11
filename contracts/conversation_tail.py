#!/usr/bin/env python3
"""Verify fenced durable checkpoint discovery across runtime switches."""

import argparse
import json
import os
from pathlib import Path
from secrets import token_urlsafe
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from conversation_write import MEMBER
from immutable_edge import expect
from kafka_relay import eventually
from session_checkpoint import FORMAT, PICO_FORMAT, PICO_RUNTIME, RUNTIME, SessionCheckpointContract

ADMISSION_PATH = "/agent-store/internal/v1/admission/{}/{}"
NATIVE_SECRET = "tail-private-native-state"


def event(number, runtime="other"):
    return {"eventId": f"tail-{number}", "turnNumber": number,
            "payload": {"runtime": runtime, "messages": [{"role": "user", "content": f"turn {number}"}]}}


def view(row):
    return {"eventId": row["eventId"], "turn": row["turnNumber"], "payload": row["payload"]}


class ConversationTailContract(SessionCheckpointContract):
    def __init__(self, server, kafka_bin, bootstrap, port, logs):
        super().__init__(server, kafka_bin, bootstrap, port, logs)
        self.admission_token = token_urlsafe(32)

    def admission(self, action, body, expected, *, member=MEMBER, session_token=None, valid_bearer=True):
        headers = {"Content-Type": "application/json",
                   "Authorization": "Bearer " + (self.admission_token if valid_bearer else self.session_token)}
        if session_token is not None:
            headers["X-Actionbase-Session"] = f"Bearer {session_token}"
        request = Request(self.base_url + ADMISSION_PATH.format(member, action), method="POST",
                          data=json.dumps(body).encode(), headers=headers)
        try:
            response = urlopen(request, timeout=20)
        except HTTPError as error:
            response = error
        with response:
            data = json.load(response)
            expect(response.status, expected, f"{action} status ({data.get('message', '')})")
            if expected != 200:
                assert NATIVE_SECRET not in json.dumps(data)
            return data

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        records = {turn: event(turn) for turn in range(1, 21)}
        native = {}
        for number, runtime, format in ((1, RUNTIME, FORMAT), (2, PICO_RUNTIME, PICO_FORMAT), (3, RUNTIME, FORMAT)):
            records[number] = event(number, runtime)
            state = {"format": format, "messages": [], "summary": NATIVE_SECRET} if runtime == PICO_RUNTIME else {
                "format": format, "private": NATIVE_SECRET, "start": number,
            }
            native[number] = {"runtime": runtime, "format": format, "state": state}
        with self.process("tail-seed", self.initial_group, extra_env=self.external):
            for number, row in records.items():
                if number in native:
                    self.private("POST", number, 202, token=self.session_token,
                                 body={**row, "checkpoint": native[number]})
                else:
                    self.write(row, cached=True)
            self.write(event(1, RUNTIME), cached=True, member=MEMBER + 1)

        admission_env = {**self.external, "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN": self.admission_token}
        identity = {"requestId": "test-tail-request", "inputHash": "a" * 64}
        with self.process("tail-pending", self.initial_group, extra_env=admission_env):
            grant = self.admission("claim", {**identity, "throughTurn": 20}, 200)
            owner = {**identity, "ownerToken": grant["ownerToken"]}
            tail = {**owner, "throughTurn": 20, "runtime": PICO_RUNTIME, "format": PICO_FORMAT}
            self.admission("tail", tail, 401, valid_bearer=False, session_token=self.session_token)
            self.admission("tail", tail, 401)
            self.admission("tail", tail, 401, session_token=self.admission_token)
            self.admission("tail", {**tail, "ownerToken": "stale"}, 409, session_token=self.session_token)
            self.admission("tail", tail, 409, member=MEMBER + 1, session_token=self.session_token)
            self.admission("tail", {**tail, "throughTurn": 19}, 409, session_token=self.session_token)
            self.admission("tail", {**tail, "format": FORMAT}, 409, session_token=self.session_token)
            self.admission("tail", {**tail, "beforeTurn": 21}, 400, session_token=self.session_token)
            self.admission("tail", tail, 503, session_token=self.session_token)
            with self.worker(self.token, "tail"):
                eventually("mixed runtime records to apply", lambda: self.committed(self.initial_group) == 21)
            expect(self.cache("clear"), 1, "remove retained display turns")

        with self.process("tail-cold", self.initial_group, extra_env=admission_env):
            self.admission("start", owner, 200)
            first = self.admission("tail", tail, 200, session_token=self.session_token)
            expect(first, {"throughTurn": 20, "runtime": PICO_RUNTIME, "format": PICO_FORMAT,
                           "checkpoint": None, "gap": [view(records[turn]) for turn in range(5, 21)], "beforeTurn": 5},
                   "full first page contains only durable public gap")
            second = self.admission("tail", {**tail, "beforeTurn": 5}, 200, session_token=self.session_token)
            expect(second, {"throughTurn": 20, "runtime": PICO_RUNTIME, "format": PICO_FORMAT, "checkpoint": {
                **native[2], "turnNumber": 2, "eventId": records[2]["eventId"],
            }, "gap": [view(records[turn]) for turn in (3, 4)], "beforeTurn": 2}, "exact Pico checkpoint and gap")

            nano = {**tail, "runtime": RUNTIME, "format": FORMAT}
            newest = self.admission("tail", {**nano, "beforeTurn": 5}, 200, session_token=self.session_token)
            expect(newest["checkpoint"], {**native[3], "turnNumber": 3, "eventId": records[3]["eventId"]},
                   "latest exact Nanobot suffix behind foreign rows")
            older = self.admission("tail", {**nano, "beforeTurn": newest["beforeTurn"]}, 200,
                                   session_token=self.session_token)
            expect(older["checkpoint"], {**native[1], "turnNumber": 1, "eventId": records[1]["eventId"]},
                   "older exact Nanobot suffix")
            expect(older["gap"], [view(records[2])], "foreign durable row between Nanobot snapshots")
            expect(older["beforeTurn"], None, "end of backwards pagination")
            self.admission("release", {**owner, "noEffects": True}, 200)
            self.admission("tail", tail, 409, session_token=self.session_token)

            other_grant = self.admission("claim", {**identity, "throughTurn": 1}, 200, member=MEMBER + 1)
            other_tail = {**tail, "ownerToken": other_grant["ownerToken"], "throughTurn": 1}
            another = self.admission("tail", other_tail, 200, member=MEMBER + 1, session_token=self.session_token)
            expect(another["checkpoint"], None, "unseen runtime may bootstrap")
            expect(another["gap"], [view(event(1, RUNTIME))], "bootstrap gap scoped to the admitted member")
            self.admission("tail", {**other_tail, "runtime": RUNTIME, "format": FORMAT},
                           409, member=MEMBER + 1, session_token=self.session_token)
        for log in (*self.logs.glob("*.log"), self.trace):
            if log.exists():
                assert NATIVE_SECRET not in log.read_text(), "native state was logged"
        print(f"Fenced durable conversation tail passed: {self.logs}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18905)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-conversation-tail-"))
    try:
        ConversationTailContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs).run()
    except Exception:
        print(f"Conversation tail evidence: {logs}")
        raise


if __name__ == "__main__":
    main()
