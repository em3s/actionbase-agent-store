#!/usr/bin/env python3
"""Verify private session checkpoints through Kafka and durable conversation recovery."""

import argparse
import json
import os
from pathlib import Path
from queue import Empty
from secrets import token_urlsafe
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from conversation_write import MEMBER, WRITE_PATH
from external_worker_batch import BATCH_PATH, ExternalWorkerBatchContract, hold_apply_acknowledgment
from immutable_edge import expect
from kafka_relay import eventually


FORMAT = "nanobot-0.5.0-completed-v1"
SECRET_STATE = "private-native-fixture"
RUNTIME = "nanobot"
SESSION_PATH = "/agent-store/internal/v1/sessions/{}"
TABLE = "/graph/v3/databases/agent_store/tables/session_checkpoints"


def turn(number):
    return {"eventId": f"checkpoint-{number}", "turnNumber": number,
            "payload": {"runtime": RUNTIME, "messages": [{"role": "user", "content": f"message {number}"}]}}


def checkpoint(number, *, state_bytes=120 * 1024):
    return {"runtime": RUNTIME, "format": FORMAT, "state": {
        "format": FORMAT, "start": number * 1000,
        "memory": SECRET_STATE + "x" * state_bytes,
    }}


class SessionCheckpointContract(ExternalWorkerBatchContract):
    def __init__(self, server, kafka_bin, bootstrap, port, logs):
        super().__init__(server, kafka_bin, bootstrap, port, logs)
        self.session_token = token_urlsafe(32)
        self.trace = logs / "trace.jsonl"
        self.external.update(ACTIONBASE_AGENT_STORE_SESSION_TOKEN=self.session_token,
                             ACTIONBASE_AGENT_STORE_TRACE_FILE=str(self.trace))

    def private(self, method, turn_number, status, *, token=None, member=MEMBER, event_id=None, body=None):
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if method == "GET":
            params = urlencode({"runtime": RUNTIME, "format": FORMAT, "throughTurn": turn_number,
                                "eventId": event_id or turn(turn_number)["eventId"]})
            path = SESSION_PATH.format(member) + f"/checkpoint?{params}"
        else:
            path = SESSION_PATH.format(member) + "/turns"
        request = Request(self.base_url + path, data=json.dumps(body).encode() if body is not None else None,
                          method=method, headers=headers)
        try:
            response = urlopen(request, timeout=20)
        except HTTPError as error:
            response = error
        with response:
            data = json.load(response)
            expect(response.status, status, f"private checkpoint {method} status")
            if SECRET_STATE in json.dumps(data) and (method != "GET" or status != 200):
                raise AssertionError("Private state was unexpectedly returned")
            return data

    def verify_private(self, number):
        expect(self.private("GET", number, 200, token=self.session_token), {
            **checkpoint(number), "turnNumber": number, "eventId": turn(number)["eventId"],
        }, "exact private checkpoint")

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        public = WRITE_PATH.format(MEMBER)
        last_turn = 10
        with self.process("checkpoint-pending", self.initial_group, extra_env=self.external):
            candidate = {**turn(2), "checkpoint": checkpoint(2)}
            self.private("POST", 2, 401, body=candidate)
            self.private("POST", 2, 401, token=self.token, body=candidate)
            self.private("GET", 2, 401)
            self.private("GET", 2, 401, token=self.token)
            expect(self.request("POST", public, candidate)[0], 400, "ordinary append refuses private checkpoint")
            self.private("POST", 2, 400, token=self.session_token, body={
                **candidate, "payload": {"runtime": "picoclaw"},
            })
            self.private("POST", 2, 400, token=self.session_token, body={
                **candidate, "checkpoint": {**checkpoint(2), "state": {"format": "wrong"}},
            })
            self.private("POST", 2, 413, token=self.session_token, body={
                **candidate, "checkpoint": checkpoint(2, state_bytes=128 * 1024),
            })
            expect(self.end_offset(), 0, "rejected requests leave the broker unchanged")
            self.write(turn(1), cached=True)
            for number in range(2, last_turn + 1):
                response = self.private("POST", number, 202, token=self.session_token,
                                        body={**turn(number), "checkpoint": checkpoint(number)})
                expect(response, {"eventId": turn(number)["eventId"], "cached": True}, "private append acknowledgement")
            self.private("GET", 2, 503, token=self.session_token)
            self.private("GET", 2, 409, token=self.session_token, event_id="foreign-event")
            self.private("GET", 2, 409, token=self.session_token, member=MEMBER + 1)
            expect(self.cache("inspect")["entries"][-1]["event"], {
                "kind": "conversation", "memberId": MEMBER, **turn(last_turn),
            }, "Redis carries display payload only")
            status, body = self.request("GET", f"{public}?limit=1&throughTurn={last_turn}")
            expect((status, body), (200, {"turns": [{
                "eventId": turn(last_turn)["eventId"], "turn": last_turn, "payload": turn(last_turn)["payload"],
            }]}), "public pending read contains display payload only")
            expect(self.request("GET", TABLE)[0], 200, "checkpoint schema is registered")
            expect(self.request("GET", f"{TABLE}/edges/scan/by_turn?start={MEMBER}&direction=OUT")[0],
                   403, "generic graph scan cannot read checkpoints")

            with hold_apply_acknowledgment(self.base_url) as (proxy, observed, release):
                with self.worker(self.token, "checkpoint-crash", apply_url=proxy, batch_size=last_turn) as (process, _):
                    try:
                        path, batch, status = observed.get(timeout=45)
                    except Empty:
                        raise AssertionError("Worker sent no apply batch") from None
                    expect(path, BATCH_PATH, "worker uses byte-bounded batch path")
                    expect(status, 204, "first apply writes a complete durable batch")
                    if len(batch) >= last_turn:
                        raise AssertionError("Checkpoint payloads must be split below the HTTP size bound")
                    self.verify_private(2)
                    expect(self.committed(self.initial_group), None, "HTTP completion not yet acknowledged")
                    process.kill()
                    process.wait(timeout=10)
                    release.set()

            with self.worker(self.token, "checkpoint-replay", batch_size=last_turn):
                eventually("replayed checkpoint records to reach the expected offset",
                           lambda: self.committed(self.initial_group) == last_turn)
                self.verify_private(2)
                self.verify_private(last_turn)
                self.private("GET", 1, 409, token=self.session_token)
                self.private("GET", 2, 409, token=self.session_token, event_id="wrong-event")
                expect(self.end_offset(), last_turn, "worker replay does not publish records")
            expect(self.cache("clear"), 1, "remove the isolated hot conversation stream")

        with self.process("checkpoint-cold", self.initial_group, extra_env=self.external):
            self.verify_private(2)
            self.verify_private(last_turn)
            self.visible_turns([turn(last_turn)])
            expect(self.request("GET", f"{TABLE}/edges/get?source={MEMBER}&target=nanobot")[0],
                   403, "generic graph point route cannot read checkpoints")
        embedded = {**self.external, "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE": "embedded"}
        with self.process("checkpoint-embedded", self.initial_group, extra_env=embedded):
            number = last_turn + 1
            self.private("POST", number, 202, token=self.session_token,
                         body={**turn(number), "checkpoint": checkpoint(number)})
            eventually("embedded relay to acknowledge the new turn and checkpoint",
                       lambda: self.committed(self.initial_group) == number)
            self.verify_private(number)
            expect(self.end_offset(), number, "embedded apply does not publish records")
        for log in (*self.logs.glob("*.log"), self.trace):
            if log.exists() and SECRET_STATE in log.read_text():
                raise AssertionError("Private checkpoint state appeared in trace or logs")
        print("Checkpoint transport passed auth, projections, byte-bounded apply, crash replay, cold recovery")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18893)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-session-checkpoint-"))
    try:
        SessionCheckpointContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs).run()
    except Exception:
        print(f"Session checkpoint evidence: {logs}")
        raise


if __name__ == "__main__":
    main()
