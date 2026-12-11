#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Reconcile real native jobs after a service process dies without releasing them."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
from secrets import token_hex
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Event

from owner_agents import ROOT, NAMES, call, completion, eventually, model_fixture, route, tool_call, unused_actionbase
from service_stop import StopContract

CLEAN = "Hold a synthetic turn without writing a managed file."
EFFECT = "Write a managed workspace file before holding this synthetic turn."
NEXT = "Accept a fresh request at the interrupted turn's cursor."
SAVED = "The committed synthetic change survives worker loss."
LEASE_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS"


class ReconcileContract(StopContract):
    def __init__(self, args, backend, logs):
        super().__init__(args, backend, logs)
        self.holds = {message: (Event(), Event()) for message in (CLEAN, EFFECT)}

    @contextmanager
    def killable(self, origin, provider):
        command, env = self.settings(self.members, origin, provider, "crash")
        with (self.logs / "crash.log").open("wb") as log:
            with subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log, start_new_session=True) as process:
                def ready():
                    assert process.poll() is None, "Scoped service failed during startup"
                    try:
                        return call(self.args.port, "GET", route(NAMES[0], "execute"))[0] == 401
                    except (ConnectionError, TimeoutError):
                        return False

                try:
                    eventually("scoped worker readiness", ready)
                    yield process
                finally:
                    if process.poll() is None:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait(timeout=10)

    def respond(self, request):
        rows = request["messages"]
        message, = (row["content"] for row in rows if row["role"] == "user")
        tools = [row for row in rows if row["role"] == "tool"]
        if message == NEXT:
            assert not tools
            return completion("A fresh request completed.")
        if message == EFFECT and not tools:
            return tool_call("reconcile_workspace_write", "write_file", {"path": "USER.md", "content": SAVED})
        if message == CLEAN:
            assert not tools
        else:
            assert message == EFFECT and len(tools) == 1
            assert tools[0]["tool_call_id"] == "reconcile_workspace_write"
            assert tools[0]["content"].startswith(f"Successfully wrote {len(SAVED)} characters to ")
        entered, release = self.holds[message]
        entered.set()
        assert release.wait(20), "The killed worker's model gate was not released."
        return completion("This provisional reply must never become accepted.")

    @staticmethod
    def unknown(body):
        return 503, {"status": "unknown", "requestId": body["requestId"], "turn": 1}

    def reconcile(self, name, body, credential=None):
        return self.invoke("POST", name, "reconcile", body=body, credential=credential)

    def run(self):
        bodies = {name: self.body(token_hex(16), message) for name, message in zip(NAMES, self.holds, strict=True)}
        repos = {name: self.repository(self.members[name]) for name in NAMES}
        expected_workspace = dict(zip(NAMES, ({"revision": 0, "files": {}},
                                               {"revision": 1, "files": {"USER.md": SAVED}}), strict=True))
        with unused_actionbase() as (poisoned, unexpected), model_fixture(self.respond) as (provider, requests):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poisoned
            with ThreadPoolExecutor(max_workers=2) as pool:
                with self.killable(origin, provider) as process:
                    pending = {name: pool.submit(self.execute_body, name, body) for name, body in bodies.items()}
                    try:
                        for entered, _ in self.holds.values():
                            assert entered.wait(12), "The actual native runtime never reached the hold."
                        for name, body in bodies.items():
                            assert self.reconcile(name, body) == self.unknown(body)
                            assert self.admission_receipt(name, body["requestId"], 1)[1]["status"] == "recorded"
                            assert repos[name].read_workspace() == expected_workspace[name]
                            peer = next(candidate for candidate in NAMES if candidate != name)
                            assert self.reconcile(name, body, credential=peer)[0] == 401
                            assert self.reconcile(peer, body) == self.unknown(body)
                            for mismatch in ({"message": "Different input."}, {"throughTurn": 1}):
                                assert self.reconcile(name, body | mismatch)[0] == 409
                            assert not pending[name].done()
                        assert len(requests) == 3
                        os.killpg(process.pid, signal.SIGKILL)
                        assert process.wait(timeout=10) == -signal.SIGKILL
                    finally:
                        for _, release in self.holds.values():
                            release.set()
                    for pending_reply in pending.values():
                        try:
                            pending_reply.result(timeout=10)
                        except ConnectionError:
                            pass
                        else:
                            raise AssertionError("A killed worker returned an HTTP result.")
            with self.service(self.members, origin, provider, "recovery"):
                terminal = {}
                for index, (name, body) in enumerate(bodies.items()):
                    expected = (409, {"status": "interrupted", "requestId": body["requestId"], "turn": 1,
                                      "managedChangesPreserved": index == 1})

                    def settled():
                        result = self.reconcile(name, body)
                        assert result in (expected, self.unknown(body)), result
                        return result == expected

                    eventually("durable post-crash interruption", settled)
                    terminal[name] = expected
                    assert self.reconcile(name, body) == expected
                    assert self.invoke("GET", name, self.receipt(body)) == expected
                    assert self.execute_body(name, body) == expected
                    self.assert_no_turn(repos[name])
                    assert repos[name].read_workspace() == expected_workspace[name]
                assert len(requests) == 3, "Reconcile or ordinary retry re-entered the original native turn."
                for name, body in bodies.items():
                    next_body = self.body(token_hex(16), NEXT)
                    status, result = self.execute_body(name, next_body)

                    def accepted():
                        nonlocal status, result
                        if status == 503:
                            status, result = self.invoke("GET", name, self.receipt(next_body))
                        assert status in (200, 503), (status, result)
                        return status == 200

                    eventually("fresh request at the same cursor", accepted)
                    assert result["status"] == "accepted" and result["turn"] == 1
                    assert self.reconcile(name, body) == terminal[name]
                    assert self.execute_body(name, body) == terminal[name]
                    assert repos[name].read_workspace() == expected_workspace[name]
                assert len(requests) == 5, "A settled request executed more than once."
            assert not unexpected
        print(f"{self.backend}: live reconciliation withheld; actual worker loss retained exact interruption and managed effects.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29726)
    args = parser.parse_args()
    lease = int(os.environ.get(LEASE_ENV, "0"))
    if not 4 <= lease <= 8:
        parser.error(f"Run the isolated authority and fixture with {LEASE_ENV} from 4 to 8 seconds.")
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="service-reconcile-") as directory:
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            ReconcileContract(args, backend, logs).run()


if __name__ == "__main__":
    main()
