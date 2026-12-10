#!/usr/bin/env python3
"""Exercise Kafka replay and fail-stop offsets against Agent Store with SlateDB."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from uuid import uuid4

from immutable_edge import Contract, EVENTS, TABLE, expect


def eventually(description, predicate, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {description}")


class RelayContract:
    def __init__(self, server, kafka_bin, bootstrap, port, logs):
        self.server = server
        self.kafka_bin = kafka_bin
        self.bootstrap = bootstrap
        self.port = port
        self.logs = logs
        self.run_id = uuid4().hex[:12]
        self.topic = f"actionbase-agent-store-contract-{self.run_id}"
        self.initial_group = f"{self.topic}-initial"
        self.replay_group = f"{self.topic}-replay"
        self.base_url = f"http://127.0.0.1:{port}"
        self.http = Contract(self.base_url, f"relay_{self.run_id}", None)

    def kafka(self, name, *args, input_data=None, allow_failure=False):
        result = subprocess.run(
            [str(self.kafka_bin / f"kafka-{name}.sh"), "--bootstrap-server", self.bootstrap, *args],
            input=input_data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=35,
        )
        if result.returncode and not allow_failure:
            detail = (result.stderr or result.stdout).strip()
            raise AssertionError(f"kafka-{name} exited with {result.returncode}: {detail}")
        return result.stdout.strip() if result.returncode == 0 else ""

    def publish(self, *events):
        self.kafka(
            "console-producer", "--topic", self.topic, "--producer-property", "acks=all",
            input_data="".join(json.dumps(event) + "\n" for event in events),
        )

    def committed(self, group):
        result = self.kafka("consumer-groups", "--describe", "--group", group, allow_failure=True)
        for line in result.splitlines():
            columns = line.split()
            if len(columns) >= 4 and columns[:3] == [group, self.topic, "0"]:
                return int(columns[3]) if columns[3].isdigit() else None
        return None

    def end_offset(self):
        result = self.kafka("get-offsets", "--topic", self.topic, "--time", "latest")
        topic, partition, offset = result.split(":")
        expect((topic, partition), (self.topic, "0"), "input topic and partition")
        return int(offset)

    def health(self):
        try:
            with urlopen(f"{self.base_url}/health", timeout=2) as response:
                return response.status
        except HTTPError as response:
            with response:
                return response.code
        except (URLError, TimeoutError):
            return None

    @contextmanager
    def process(self, phase, group=None, *, topic=None, extra_env=None):
        # The fixture must only write to the process it launches.
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.port))
        env = {
            **os.environ,
            "ACTIONBASE_AGENT_STORE_STORAGE": "slatedb",
            "ACTIONBASE_AGENT_STORE_HOST": "127.0.0.1",
            "ACTIONBASE_AGENT_STORE_PORT": str(self.port),
            "ACTIONBASE_AGENT_STORE_SLATE_PATH": f"{os.getenv('ACTIONBASE_AGENT_STORE_SLATE_PATH', 'relay_contract')}/{self.run_id}",
        }
        if extra_env:
            env.update(extra_env)
        options = {
            "ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS": self.bootstrap,
            "ACTIONBASE_AGENT_STORE_KAFKA_TOPIC": topic or self.topic,
            "ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID": group,
        }
        if group:
            env.update(options)
        else:
            for key in options:
                env.pop(key, None)
        log_path = self.logs / f"{phase}.log"
        with log_path.open("wb") as output:
            process = subprocess.Popen([str(self.server)], env=env, stdout=output, stderr=output)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"Agent Store exited during {phase}; see {log_path}")
                    return self.health() == 200

                eventually(f"Agent Store readiness during {phase}", ready)
                yield
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()

    def event(self, event_id, rows):
        return {
            "eventId": event_id, "database": self.http.database, "table": TABLE,
            "mutations": [
                {
                    "type": "INSERT",
                    "edge": {
                        "version": sequence, "source": 1, "target": target,
                        "properties": {"seq": sequence, "payload": payload},
                    },
                }
                for sequence, target, payload in rows
            ],
        }

    def run(self):
        self.kafka(
            "topics", "--create", "--topic", self.topic, "--partitions", "1",
            "--replication-factor", "1",
        )
        event = self.event("event-1", EVENTS)
        with self.process("initial", self.initial_group):
            self.http.request(
                "POST", "/graph/v3/databases",
                body={"database": self.http.database, "comment": "Kafka relay contract"},
            )
            self.http.request("POST", self.http.tables, body=self.http.table_request())
            self.publish(event)
            eventually("initial successful commit", lambda: self.committed(self.initial_group) == 1)
            self.http.verify()
            expect(self.end_offset(), 1, "initial input topic end offset")

        with self.process("storage-only-restart"):
            self.http.verify()
            expect(self.committed(self.initial_group), 1, "commit persisted across restart")

        with self.process("replay", self.replay_group):
            # A fresh group replays offset zero after the same SlateDB write is durable.
            eventually("successful replay commit", lambda: self.committed(self.replay_group) == 1)
            self.http.verify()
            expect(self.end_offset(), 1, "replay did not re-publish to input topic")

            conflict_rows = [(1002, "m3", "different payload"), *EVENTS[1:]]
            self.publish(
                self.event("event-1", conflict_rows),
                self.event("event-2", [(1003, "m4", "must not be applied")]),
            )
            eventually("fail-stop health after conflicting event", lambda: self.health() == 503)
            expect(self.committed(self.replay_group), 1, "failed offset was not committed")
            expect(self.end_offset(), 3, "conflict did not re-publish to input topic")
            self.http.verify()

        print(
            f"Kafka relay passed for {self.topic}: initial and replay commits=1, "
            "conflict commit still=1, input end offset=3, durable SlateDB scan verified"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path, help="Kafka distribution bin directory")
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=18882)
    parser.add_argument(
        "--server", type=Path,
        default=Path(__file__).resolve().parents[1] / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store",
    )
    args = parser.parse_args()
    if not os.access(args.server, os.X_OK):
        parser.error(f"server launcher is not executable: {args.server}")
    if not os.getenv("ACTIONBASE_AGENT_STORE_SLATE_URL"):
        parser.error("set ACTIONBASE_AGENT_STORE_SLATE_URL to the SlateDB S3 bucket URL")

    logs = Path(tempfile.mkdtemp(prefix="actionbase-relay-contract-"))
    contract = RelayContract(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.port, logs)
    try:
        contract.run()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"relay contract failed: {error}\nTopic: {contract.topic}\nServer logs: {logs}", file=sys.stderr)
        return 1
    print(f"Server logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
