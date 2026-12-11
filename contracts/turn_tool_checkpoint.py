#!/usr/bin/env python3
"""Check the private nanobot tool boundary through a real authority restart."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import randbits, token_hex, token_urlsafe
from signal import SIGKILL
import socket
import subprocess
from tempfile import mkdtemp
from time import sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from immutable_edge import expect
from kafka_relay import RelayContract, eventually


FORMAT = "nanobot-0.5.0-read-checkpoint-v1"
TABLE = "/graph/v3/databases/agent_store/tables/turn_tool_checkpoints"
PRIVATE_RESULT = "synthetic private workspace fact"


def request_identity(message):
    return {"requestId": token_hex(16), "inputHash": sha256(message.encode()).hexdigest()}


def snapshot(event_id, message):
    """Project the first stock tools_completed boundary for one managed read."""
    input_id = "user:" + event_id
    call_id = "call_fixture_read"
    return {
        "generation": token_hex(16),
        "pendingUser": {"role": "user", "content": message, "timestamp": "2026-01-01T00:00:00Z",
                        "input_id": input_id, "webui_turn_id": event_id},
        "runtimeCheckpoint": {
            "phase": "tools_completed", "iteration": 0, "model": "demo-model",
            "pending_tool_calls": [], "preceding_messages": [], "consumed_followup_ids": [],
            "provider_state_checkpoint_version": "v1",
            "assistant_message": {
                "role": "assistant", "content": None, "_meta": {"response_input_ids": [input_id]},
                "tool_calls": [{"id": call_id, "type": "function", "function": {
                    "name": "read_file", "arguments": '{"path":"USER.md"}',
                }}],
            },
            "completed_tool_results": [
                {"role": "tool", "name": "read_file", "tool_call_id": call_id, "content": PRIVATE_RESULT},
            ],
        },
    }


class ToolCheckpointContract(RelayContract):
    def __init__(self, args, logs):
        super().__init__(args.server, args.kafka_bin, args.bootstrap, args.port, logs)
        self.admission_token = token_urlsafe(32)
        self.session_token = token_urlsafe(32)
        self.lease_seconds = 5

    @contextmanager
    def authority(self, phase):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.port))
        env = {**os.environ,
               "ACTIONBASE_AGENT_STORE_HOST": "127.0.0.1", "ACTIONBASE_AGENT_STORE_PORT": str(self.port),
               "ACTIONBASE_AGENT_STORE_STORAGE": "slatedb",
               "ACTIONBASE_AGENT_STORE_SLATE_PATH": f"tool_checkpoint_contract/{self.run_id}",
               "ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS": self.bootstrap,
               "ACTIONBASE_AGENT_STORE_KAFKA_TOPIC": self.topic,
               "ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID": self.initial_group,
               "ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE": "embedded",
               "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED": "true",
               "ACTIONBASE_AGENT_STORE_SESSION_TOKEN": self.session_token,
               "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN": self.admission_token,
               "ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS": str(self.lease_seconds)}
        with (self.logs / f"{phase}.log").open("wb") as output:
            process = subprocess.Popen([str(self.server)], env=env, stdout=output, stderr=output)
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"Authority exited during {phase}")
                    return self.health() == 200

                eventually(f"authority readiness during {phase}", ready)
                yield process
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=10)

    def request(self, path, status, *, data=None, session=True, method=None, owner_token=None):
        headers = {"Authorization": f"Bearer {self.admission_token}", "Content-Type": "application/json"}
        if session:
            headers["X-Actionbase-Session"] = f"Bearer {self.session_token}"
        if owner_token:
            headers["X-Actionbase-Owner"] = owner_token
        request = Request(self.base_url + path, data=None if data is None else json.dumps(data).encode(),
                          method=method, headers=headers)
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, status, path)
            return json.load(response)

    def call(self, member, action, status, body, **options):
        return self.request(f"/agent-store/internal/v1/admission/{member}/{action}", status, data=body, **options)

    def start(self, member, identity):
        grant = self.call(member, "claim", 200, {**identity, "throughTurn": 0})
        owner = {**identity, "ownerToken": grant["ownerToken"]}
        self.call(member, "start", 200, owner)
        return grant["eventId"], owner

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        member, peer, effectful, abandoned = (randbits(60) + 1 for _ in range(4))
        message = "Read the scoped profile."
        identity = request_identity(message)
        read, save = "tool-checkpoint-read", "tool-checkpoint-save"
        with self.authority("before-crash") as authority:
            event_id, owner = self.start(member, identity)
            state = snapshot(event_id, message)
            write = {**owner, "state": state}
            expect(self.call(member, read, 200, owner), {"status": "absent"}, "new attempt has no snapshot")
            self.call(member, save, 401, write, session=False)
            malformed = deepcopy(write)
            malformed["state"]["runtimeCheckpoint"]["completed_tool_results"][0]["tool_call_id"] = "incorrect"
            self.call(member, save, 400, malformed)
            expect(self.call(member, save, 200, write), {"status": "saved"}, "first save")
            expect(self.call(member, save, 200, write), {"status": "saved"}, "exact retry")
            changed = deepcopy(write)
            changed["state"]["runtimeCheckpoint"]["completed_tool_results"][0]["content"] = "changed"
            self.call(member, save, 409, changed)
            self.call(peer, read, 409, owner)
            self.request(f"{TABLE}/edges/get?source={member}&target=active", 403)
            self.call(member, "claim", 409, {**request_identity("other"), "throughTurn": 0})
            expect(self.end_offset(), 0, "tool checkpoint alone publishes no Kafka record")
            authority.kill()
            expect(authority.wait(timeout=10), -SIGKILL, "authority lost without graceful shutdown")

        sleep(self.lease_seconds + 0.2)
        with self.authority("after-crash"):
            grant = self.call(member, "claim", 200, {**identity, "throughTurn": 0})
            expect(grant["eventId"], event_id, "takeover keeps the event")
            expect(grant["ownerToken"] != owner["ownerToken"], True, "takeover grants a new owner token")
            successor = {**identity, "ownerToken": grant["ownerToken"]}
            self.call(member, read, 409, owner)
            self.call(member, read, 409, successor)
            self.call(member, "start", 200, successor)
            expect(self.call(member, read, 200, successor), {"format": FORMAT, "state": state}, "exact cold checkpoint")
            self.call(member, save, 409, write)
            event = {"eventId": event_id, "turnNumber": 1, "payload": {
                "requestId": identity["requestId"], "runtime": "nanobot",
                "messages": [{"role": "user", "content": message}, {"role": "assistant", "content": "Finished."}],
            }}
            self.call(member, "complete", 200, {**successor, "event": event})
            self.call(member, read, 409, successor)
            expect(self.end_offset(), 1, "completion publishes one record")
            self.verify_retirement(effectful, abandoned, read, save)

    def verify_retirement(self, effectful, abandoned, read, save):
        old_event, old_owner = self.start(abandoned, request_identity("abandoned"))
        self.call(abandoned, save, 200, {**old_owner, "state": snapshot(old_event, "abandoned")})
        effect_identity = request_identity("effectful")
        effect_event, effect_owner = self.start(effectful, effect_identity)
        self.request(f"/agent-store/internal/v1/admission/{effectful}/workspace", 200,
                     data={"revision": 0, "files": {"USER.md": "saved once"}}, method="PUT",
                     owner_token=effect_owner["ownerToken"])
        self.call(effectful, save, 409, {**effect_owner, "state": snapshot(effect_event, "effectful")})
        sleep(self.lease_seconds + 0.2)
        expect(self.call(effectful, "claim", 200, {**effect_identity, "throughTurn": 0}),
               {"status": "interrupted", "turnNumber": 1, "hasEffects": True}, "mutating owner is interrupted")
        self.call(effectful, read, 409, effect_owner)
        _, replacement = self.start(abandoned, request_identity("distinct replacement"))
        expect(self.call(abandoned, read, 200, replacement), {"status": "absent"}, "different request sees no snapshot")
        self.call(abandoned, read, 409, old_owner)


def main(contract_type=ToolCheckpointContract):
    repository = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=repository /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", type=Path, required=True)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--port", type=int, default=29493)
    args = parser.parse_args()
    logs = Path(mkdtemp(prefix="agent-store-tool-checkpoint-"))
    try:
        contract_type(args, logs).run()
    except Exception:
        print(f"Tool checkpoint evidence: {logs}")
        raise
    print(f"Private tool checkpoint crash contract passed. Evidence: {logs}")


if __name__ == "__main__":
    main()
