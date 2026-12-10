#!/usr/bin/env python3
"""Check real Kafka worker batch delivery and atomic durable conversation apply."""

import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from queue import Empty, Queue
import subprocess
import sys
import tempfile
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from conversation_write import MEMBER, TURNS, WRITE_PATH
from external_worker import ExternalWorkerContract
from immutable_edge import expect
from kafka_relay import eventually

BATCH_PATH = "/agent-store/internal/v1/apply-turns"


@contextmanager
def hold_apply_acknowledgment(target):
    """Forward worker requests locally and hold a successful response for inspection."""
    requests = Queue()
    release = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            headers = {"Content-Type": "application/json"}
            authorization = self.headers.get("Authorization")
            if authorization:
                headers["Authorization"] = authorization
            request = Request(target + self.path, data=data, headers=headers, method="POST")
            try:
                response = urlopen(request, timeout=10)
            except HTTPError as error:
                response = error
            with response:
                status, body = response.status, response.read()
            requests.put((self.path, json.loads(data), status))
            if status == 204 and not release.wait(timeout=8):
                self.send_error(504, "test acknowledgment release timed out")
                return
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def log_message(self, _format, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as proxy:
        thread = Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{proxy.server_port}", requests, release
        finally:
            release.set()
            proxy.shutdown()
            thread.join(timeout=5)


def envelope(turn):
    return {"kind": "conversation", "memberId": MEMBER, **turn}


class ExternalWorkerBatchContract(ExternalWorkerContract):
    def apply_batch(self, events, status, token):
        self.apply(status, token, path=BATCH_PATH, event=events)

    def missing_turn(self, turn):
        path = f"{WRITE_PATH.format(MEMBER)}?limit=1&throughTurn={turn}"
        status, body = self.request("GET", path)
        expect(status, 503, f"turn {turn} must be absent: {body}")
        expect(body.get("message"), "Recent turns are temporarily incomplete", f"turn {turn} absence")

    def visible_turns(self, turns):
        path = f"{WRITE_PATH.format(MEMBER)}?limit={len(turns)}&throughTurn={turns[-1]['turnNumber']}"
        expected = {"turns": [
            {"eventId": turn["eventId"], "turn": turn["turnNumber"], "payload": turn["payload"]}
            for turn in turns
        ]}

        def visible():
            status, body = self.request("GET", path)
            if status == 503:
                return False
            expect(status, 200, f"batch read status: {body}")
            expect(body, expected, "exact ordered durable batch")
            return True

        eventually("all durable turns to be readable", visible, timeout=5)

    def verify_worker_batch(self):
        with hold_apply_acknowledgment(self.base_url) as (proxy, requests, release):
            with self.worker(self.token, "batch", apply_url=proxy, batch_size=len(TURNS)) as (process, log):
                try:
                    observed = requests.get(timeout=45)
                except Empty as error:
                    raise AssertionError(f"worker sent no apply request; see {log}") from error
                try:
                    expect(observed, (BATCH_PATH, [envelope(turn) for turn in TURNS], 204),
                           "one authenticated apply request contains the ordered partition batch")
                    self.visible_turns(TURNS)
                    expect(self.committed(self.initial_group), None,
                           "offsets are uncommitted while the durable HTTP reply is held")
                finally:
                    release.set()

                def committed():
                    if process.poll() is not None:
                        raise AssertionError(f"worker stopped before committing the batch; see {log}")
                    return self.committed(self.initial_group) == len(TURNS)

                eventually("worker to commit the full batch after the HTTP reply", committed)
                expect(requests.empty(), True, "no additional apply requests for the same batch")
                expect(self.end_offset(), len(TURNS), "batch worker must not re-publish")

    def verify_atomic_rejection(self):
        fourth = {"eventId": "conversation-event-4", "turnNumber": 4, "payload": {"text": "turn 4"}}
        valid = envelope(fourth)
        self.apply_batch([valid], 401, None)
        self.missing_turn(4)
        invalid_tail = {**valid, "kind": "not-a-conversation"}
        self.apply_batch([valid, invalid_tail], 400, self.token)
        self.missing_turn(4)
        conflict = {**envelope(TURNS[0]), "payload": {"text": "must not replace stored turn"}}
        self.apply_batch([valid, conflict], 503, self.token)
        self.missing_turn(4)
        self.visible_turns(TURNS)

        self.apply_batch([valid], 204, self.token)
        self.apply_batch([valid], 204, self.token)
        self.visible_turns([*TURNS, fourth])
        return fourth

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.process("batch-input", self.initial_group, extra_env=self.external):
            for turn in TURNS:
                self.write(turn, cached=True)
            expect(self.committed(self.initial_group), None, "no worker before batch delivery")
            expect(self.end_offset(), len(TURNS), "same-partition input batch end offset")

        redis_prefix = self.write_env["ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX"]
        cold = {**self.external, "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX": redis_prefix + ":cold"}
        with self.process("batch-external", self.initial_group, extra_env=cold):
            self.missing_turn(1)
            self.missing_turn(3)
            self.verify_worker_batch()
            fourth = self.verify_atomic_rejection()
            expect(self.end_offset(), len(TURNS), "direct apply and replay must not re-publish")

        read_only = {
            **self.write_env,
            "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE": "embedded",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED": "false",
            "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_PREFIX": redis_prefix + ":restart",
        }
        with self.process("batch-durable-restart", extra_env=read_only):
            self.visible_turns([*TURNS, fourth])
            expect(self.committed(self.initial_group), len(TURNS), "batch offset survives restart")
        print(
            f"External worker batch contract passed for {self.topic}: one batch, commit after durable HTTP reply, "
            "invalid and conflicting batches leave no partial turns, valid replay survives restart"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path, help="Kafka distribution bin directory")
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18887)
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
    logs = Path(tempfile.mkdtemp(prefix="agent-store-batch-worker-contract-"))
    contract = ExternalWorkerBatchContract(
        args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs,
    )
    try:
        contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"External worker batch contract failed: {error}\nTopic: {contract.topic}\nLogs: {logs}",
              file=sys.stderr)
        return 1
    print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
