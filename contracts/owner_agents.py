#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Compare one agent per process with two independent agents under one service owner."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
from secrets import randbits, token_hex, token_urlsafe
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
from time import monotonic, sleep

from backend_parity_browser import DSN_ENV, unused_actionbase
from kafka_relay import eventually
from native_nanobot_browser import completion, tool_call
from stateless_workspace import model_fixture

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from nanobot_checkpoint import CheckpointError, NanobotCheckpointTransport
from postgres_repository import PostgresRepository
from repository import ActionbaseRepository
from turn_admission import TurnAdmission, request_fingerprint

NAMES = ("studio/alpha", "studio/beta")
FOREIGN = "other/alpha"
SESSION_ENV = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
ADMISSION_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN"
FIRST = "Read the synthetic workspace using the native read tool."
NEXT = "Recall the exact earlier tool observation without another tool invocation."
TOOL_ID = "same-owner-workspace-read"
MEMORY_SCOPE = {"runtime": "zeroclaw"}


def call(port, method, path, token=None, body=None):
    headers = {"Authorization": f"Bearer {token}"} if token is not None else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    connection = HTTPConnection("127.0.0.1", port, timeout=40)
    try:
        encoded = json.dumps(body) if isinstance(body, dict) else body
        connection.request(method, path, encoded, headers)
        response = connection.getresponse()
        return response.status, json.load(response)
    finally:
        connection.close()


def route(name, suffix):
    owner, agent = name.split("/")
    return f"/agent-store/service/v1/owners/{owner}/agents/{agent}/{suffix}"


class Contract:
    def __init__(self, args, backend, logs, identities):
        self.args, self.backend, self.logs = args, backend, logs
        self.identities = identities
        self.markers = {name: f"fixture-{name}-{token_hex(12)}" for name in NAMES}
        self.tokens = {name: token_urlsafe(40) for name in (*NAMES, FOREIGN)}
        self.dsn = os.getenv(DSN_ENV)
        self.session_token = os.getenv(SESSION_ENV)
        self.admission_token = os.getenv(ADMISSION_ENV)
        if backend == "actionbase" and (not self.session_token or not self.admission_token):
            raise ValueError("Set the Actionbase session and admission bearers for the disposable authority.")
        if backend == "postgres" and not self.dsn:
            raise ValueError("Set ACTIONBASE_DEMO_POSTGRES_DSN for the disposable SQL authority.")

    def repository(self, member):
        if self.backend == "postgres":
            return PostgresRepository(self.dsn, member, checkpoints_runtime="nanobot", admission=True)
        checkpoint = NanobotCheckpointTransport(self.args.actionbase_url, member, self.session_token)
        return ActionbaseRepository(self.args.actionbase_url, member, checkpoints=checkpoint)

    def settings(self, bindings, origin, provider, tag):
        auth_path = self.logs / (tag + ".json")
        with os.fdopen(os.open(auth_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as handle:
            json.dump({name: self.tokens[name] for name in bindings}, handle)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("ACTIONBASE_DEMO_") and key not in (SESSION_ENV, ADMISSION_ENV)}
        env.update(provider)
        if self.backend == "postgres":
            env[DSN_ENV] = self.dsn
        else:
            env.update({SESSION_ENV: self.session_token, ADMISSION_ENV: self.admission_token})
        dep = ["--with", "psycopg[binary]==3.3.10"] if self.backend == "postgres" else []
        command = ["uv", "run", "--no-env-file", *dep, "examples/nanobot_web.py", "--base-url", origin,
                   "--port", str(self.args.port), "--backend", self.backend, "--service-provider", "live",
                   "--service-auth-file", str(auth_path)]
        for name, member in bindings.items():
            command.extend(("--service-agent", f"{name}={member}:nanobot"))
        return command, env

    @contextmanager
    def service(self, bindings, origin, provider, tag):
        command, env = self.settings(bindings, origin, provider, tag)
        with (self.logs / (tag + ".log")).open("wb") as log:
            with subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log, start_new_session=True) as process:
                try:
                    def ready():
                        assert process.poll() is None, "Scoped service failed during startup"
                        try:
                            return call(self.args.port, "GET", route(next(iter(bindings)), "execute"))[0] == 401
                        except (ConnectionError, TimeoutError):
                            return False

                    eventually("scoped service readiness", ready)
                    yield
                finally:
                    if process.poll() is None:
                        os.killpg(process.pid, signal.SIGTERM)
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait()

    def admission_receipt(self, name, request_id, turn, *, token=None):
        return call(self.args.port, "GET", route(name, f"turns/{request_id}?turn={turn}&admission=1"),
                    self.tokens[name] if token is None else token)

    def execute(self, name, step, *, completion_gate=None):
        request_id = self.identities[step]
        token = self.tokens[name]
        body = {"requestId": request_id, "throughTurn": step, "message": (FIRST, NEXT)[step]}
        receipt = route(name, f"turns/{request_id}?turn={step + 1}")
        assert call(self.args.port, "GET", receipt, token) == (
            503, {"status": "unknown", "requestId": request_id, "turn": step + 1},
        )
        assert self.admission_receipt(name, request_id, step + 1) == (
            404, {"status": "unseen", "requestId": request_id, "turn": step + 1},
        )
        payload = json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode("ascii")
        execute = route(name, "execute-if-unseen" if step == 0 else "execute")
        # Both deliveries use the exact same persisted request bytes and identity.
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(call, self.args.port, "POST", execute, token, payload)
            if completion_gate is None:
                second = pool.submit(call, self.args.port, "POST", execute, token, payload)
                responses = [first.result(), second.result()]
            else:
                entered, release = completion_gate
                try:
                    assert entered.wait(15), "The native model did not reach the completion gate"
                    second = pool.submit(call, self.args.port, "POST", execute, token, payload)
                    busy = second.result(timeout=5)
                    assert busy == (503, {"status": "unknown", "requestId": request_id, "turn": step + 1}), busy
                    assert self.admission_receipt(name, request_id, step + 1) == (
                        503, {"status": "recorded", "requestId": request_id, "turn": step + 1},
                    )
                    assert not first.done(), "The duplicate did not return while the native turn was held"
                finally:
                    release.set()
                responses = [first.result(), busy]
        assert all(status in (200, 503) for status, _ in responses), responses
        status, result = next((reply for reply in responses if reply[0] == 200), responses[0])
        deadline = monotonic() + 40
        while status == 503:
            assert monotonic() < deadline, "Durable receipt did not become available"
            sleep(.05)
            status, result = call(self.args.port, "GET", receipt, token)
        assert status == 200 and result["status"] == "accepted", (status, result)
        assert all(response == result for status, response in responses if status == 200)
        assert (result["requestId"], result["turn"], result["runtime"]) == (request_id, step + 1, "nanobot")
        assert result["messages"] == [{"role": "user", "content": body["message"]},
                                      {"role": "assistant", "content": f"Completed {name} step {step + 1}."}]
        assert call(self.args.port, "GET", receipt, token) == (200, result)
        assert self.admission_receipt(name, request_id, step + 1) == (200, result)
        return result

    def negatives(self, *, shared):
        sample = {"requestId": self.identities[0], "message": FIRST, "throughTurn": 0}
        alpha, beta = NAMES
        token = self.tokens[alpha]
        execute = route(alpha, "execute")
        assert call(self.args.port, "POST", execute, None, sample)[0] == 401
        for other in (beta, FOREIGN):
            assert call(self.args.port, "POST", execute, self.tokens[other], sample)[0] == 401
            assert call(self.args.port, "GET", route(other, f"turns/{self.identities[0]}?turn=1"), token)[0] == 401
            assert self.admission_receipt(other, self.identities[0], 1, token=token)[0] == 401
        assert call(self.args.port, "POST", route("studio/no-such-agent", "execute"), token, sample)[0] == 401
        assert call(self.args.port, "POST", "/agent-store/service/v1/scopes/alpha/execute", token, sample)[0] == 404
        assert call(self.args.port, "POST", execute, token, sample | {"conversationId": "other"})[0] == 400
        for malformed in ("turn=1&admission=0", "turn=1&admission=1&admission=1"):
            assert call(self.args.port, "GET", route(alpha, f"turns/{self.identities[0]}?{malformed}"), token)[0] == 400
        if shared:
            status, unknown = call(self.args.port, "GET", route(FOREIGN, f"turns/{self.identities[0]}?turn=1"), self.tokens[FOREIGN])
            assert status == 503 and unknown["status"] == "unknown"

    def check_already_admitted(self, name, repo):
        request_id = token_hex(16)
        body = {"requestId": request_id, "message": "A recorded fixture must never reach the model.", "throughTurn": 0}
        identity = {"requestId": request_id, "inputHash": request_fingerprint(body["message"], "nanobot", "live")}
        admission = (TurnAdmission.from_environment(self.args.actionbase_url, repo.member_id)
                     if self.backend == "actionbase" else repo.admission)
        grant = admission.claim(identity, 0)
        assert grant["status"] == "ready"
        request_path = route(name, "execute-if-unseen")
        token = self.tokens[name]
        unknown = (503, {"status": "unknown", "requestId": request_id, "turn": 1})
        assert call(self.args.port, "POST", request_path, token, body) == unknown
        assert call(self.args.port, "GET", route(name, f"turns/{request_id}?turn=1"), token) == unknown
        recorded = (503, {"status": "recorded", "requestId": request_id, "turn": 1})
        assert self.admission_receipt(name, request_id, 1) == recorded
        assert self.admission_receipt(name, request_id, 2) == (
            503, {"status": "unknown", "requestId": request_id, "turn": 2},
        )
        # The ready owner must still possess the grant after the first-only attempt.
        admission.release(identity, grant["ownerToken"])
        assert self.admission_receipt(name, request_id, 1) == recorded
        assert call(self.args.port, "GET", route(name, f"turns/{request_id}?turn=1"), token) == unknown
        assert call(self.args.port, "POST", request_path, token, body) == unknown
        assert call(self.args.port, "POST", request_path, token, body | {"message": "Changed fixture."})[0] == 409
        assert repo.head() == 0

    def check_storage(self, name, repository, sibling, receipt, sibling_receipt=None):
        own, foreign = self.markers[name], self.markers[sibling]
        current = repository.checkpoints._read_state(receipt["turn"], receipt["eventId"], monotonic() + 20)
        assert own in json.dumps(current) and foreign not in json.dumps(current)
        assert own not in json.dumps(receipt) and foreign not in json.dumps(receipt)
        if sibling_receipt is not None:
            try:
                repository.checkpoints._read_state(receipt["turn"], sibling_receipt["eventId"], monotonic() + 20)
            except CheckpointError as error:
                assert error.status == 409
            else:
                raise AssertionError("A sibling checkpoint was read with the wrong configured member")
        return current

    def layout(self, shared, origin, provider_callback):
        case = "shared" if shared else "standalone"
        base_member = randbits(60) + 1
        members = {name: base_member + index for index, name in enumerate((*NAMES, FOREIGN))}
        repos = {name: self.repository(member) for name, member in members.items()}
        exact = {}
        log = {}
        barrier = Barrier(2, timeout=15) if shared else None
        completion_gates = {name: (Event(), Event()) for name in NAMES}
        lock = Lock()

        def respond(request):
            rows = request["messages"]
            user = next(row["content"] for row in reversed(rows) if row["role"] == "user")
            scope, = (name for name, marker in self.markers.items() if marker in json.dumps(rows))
            tools = [(row["tool_call_id"], row["content"]) for row in rows if row["role"] == "tool"]
            if user == FIRST and not tools:
                if barrier:
                    barrier.wait()
                return tool_call(TOOL_ID, "read_file", {"path": "USER.md"})
            if user == FIRST:
                assert len(tools) == 1 and tools[0][0] == TOOL_ID and self.markers[scope] in tools[0][1]
                with lock:
                    assert scope not in log, "Native tool was unexpectedly repeated"
                    log[scope] = tools
                entered, release = completion_gates[scope]
                entered.set()
                assert release.wait(12), "The contract did not release the model completion"
                return completion(f"Completed {scope} step 1.")
            assert user == NEXT and tools == log[scope]
            ordinary = [row for row in rows if row["role"] != "tool"]
            assert self.markers[scope] not in json.dumps(ordinary)
            return completion(f"Completed {scope} step 2.")

        for name in NAMES:
            repo = repos[name]
            assert repo.head() == 0 and repo.read_workspace() == {"revision": 0, "files": {}}
            assert repo.replace_workspace({"revision": 0, "files": {"USER.md": self.markers[name]}})["revision"] == 1
            assert repo.store_memory({"key": "shared-key", "content": self.markers[name]}, {"runtime": "zeroclaw"})["content"] == self.markers[name]
        with model_fixture(respond) as (provider, requests):
            provider_callback(provider)
            groups = [(*NAMES, FOREIGN)] if shared else [(name,) for name in NAMES]
            for group in groups:
                selected = [name for name in group if name in NAMES]
                bindings = {name: members[name] for name in group}
                suffix = case + selected[0].split("/")[1]
                with self.service(bindings, origin, provider, suffix + "-before"):
                    if NAMES[0] in bindings:
                        self.negatives(shared=shared)
                    for name in selected:
                        self.check_already_admitted(name, repos[name])
                    with ThreadPoolExecutor(max_workers=len(selected)) as pool:
                        first_turns = [pool.submit(self.execute, name, 0, completion_gate=completion_gates[name])
                                       for name in selected]
                        for name, first in zip(selected, first_turns, strict=True):
                            exact[name] = [first.result()]
                    for name in selected:
                        repo = repos[name]
                        assert repo.replace_workspace({"revision": 1, "files": {}}) == {"revision": 2, "files": {}}
                with self.service(bindings, origin, provider, suffix + "-after"):
                    if shared:
                        assert self.admission_receipt(FOREIGN, self.identities[0], 1) == (
                            404, {"status": "unseen", "requestId": self.identities[0], "turn": 1},
                        )
                    for name in selected:
                        first = exact[name][0]
                        receipt = route(name, f"turns/{first['requestId']}?turn=1")
                        assert call(self.args.port, "GET", receipt, self.tokens[name]) == (200, first)
                        assert self.admission_receipt(name, first["requestId"], 1) == (200, first)
                        assert self.admission_receipt(name, first["requestId"], 2) == (
                            503, {"status": "unknown", "requestId": first["requestId"], "turn": 2},
                        )
                        body = {"requestId": first["requestId"], "throughTurn": 0, "message": FIRST}
                        assert call(self.args.port, "POST", route(name, "execute"), self.tokens[name], body) == (200, first)
                        assert call(self.args.port, "POST", route(name, "execute-if-unseen"), self.tokens[name], body) == (
                            503, {"status": "unknown", "requestId": first["requestId"], "turn": 1},
                        )
                        assert call(self.args.port, "GET", receipt, self.tokens[name]) == (200, first)
                        assert call(self.args.port, "POST", route(name, "execute"), self.tokens[name],
                                    body | {"message": "Conflicting input"})[0] == 409
                        exact[name].append(self.execute(name, 1))
        assert len(requests) == 6, "Receipt lookup/replay unexpectedly ran the native model"
        assert len({row["eventId"] for receipts in exact.values() for row in receipts}) == 4
        for name, sibling in (NAMES, NAMES[::-1]):
            repo = repos[name]
            assert repo.head() == 2 and repo.read_workspace() == {"revision": 2, "files": {}}
            assert [(item["key"], item["content"]) for item in repo.recall_memory(MEMORY_SCOPE)["memories"]] == [("shared-key", self.markers[name])]
            self.check_storage(name, repo, sibling, exact[name][0], exact[sibling][0])
        assert repos[FOREIGN].head() == 0
        assert repos[FOREIGN].recall_memory(MEMORY_SCOPE) == {"memories": []}
        print(f"{self.backend}/{case}: admission-aware receipts; ordinary and first-only duplicate delivery; exact native history")
        return {name: [{key: value for key, value in row.items() if key != "eventId"} for row in receipts]
                for name, receipts in exact.items()}

    def run(self):
        with unused_actionbase() as (poisoned, calls):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poisoned

            def reject_duplicate(provider):
                if not hasattr(self, "checked_startup"):
                    self.checked_startup = True
                    for number, detail in (
                        (12345, "service agent member IDs must be unique positive signed 64-bit integers"),
                        ("012345", "use --service-agent OWNER/AGENT=MEMBER_ID:RUNTIME"),
                    ):
                        command, env = self.settings({NAMES[0]: 12345, NAMES[1]: number},
                                                     origin, provider, f"duplicate-{number}")
                        result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=15)
                        assert result.returncode == 2 and detail in result.stderr

            standalone = self.layout(False, origin, reject_duplicate)
            shared = self.layout(True, origin, reject_duplicate)
            assert standalone == shared and not calls
            if self.backend == "actionbase":
                def unexpected_model(_):
                    raise AssertionError("Admission lookup contacted the model.")

                with model_fixture(unexpected_model) as (provider, requests):
                    with self.service({NAMES[0]: randbits(60) + 1}, poisoned, provider, "unavailable-authority"):
                        request_id = token_hex(16)
                        assert self.admission_receipt(NAMES[0], request_id, 1) == (
                            503, {"status": "unknown", "requestId": request_id, "turn": 1},
                        )
                assert calls and not requests
                print("actionbase/unavailable: authority failure stays unknown.")
            return shared


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    args = parser.parse_args()
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="owner-agent-contract-") as directory:
        identities = (token_hex(16), token_hex(16))
        results = [Contract(args, backend, Path(directory) / backend, identities) for backend in backends]
        for result in results:
            result.logs.mkdir()
        evidence = [result.run() for result in results]
        assert all(row == evidence[0] for row in evidence)
    print("Owner-agent service contract passed.")


if __name__ == "__main__":
    main()
