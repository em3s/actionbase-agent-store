#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Check scoped workspace snapshots, concurrent CAS and response loss on both stores."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import json
import os
from pathlib import Path
from secrets import randbits, token_hex
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic, sleep

from owner_agents import Contract, FOREIGN, NAMES, call, completion, model_fixture, route, tool_call, unused_actionbase
from runtime_workspace import MAX_WORKSPACE_REQUEST

FILES = ("AGENTS.md", "IDENTITY.md", "SOUL.md", "USER.md", "MEMORY.md")


class WorkspaceContract(Contract):
    def __init__(self, args, backend, logs):
        super().__init__(args, backend, logs, ())

    def api(self, name, method="GET", body=None):
        return call(self.args.port, method, route(name, "workspace"), self.tokens[name], body)

    def lost_response(self, name, body):
        """Transmit the complete PUT and leave the response unread."""
        connection = HTTPConnection("127.0.0.1", self.args.port, timeout=10)
        try:
            connection.request("PUT", route(name, "workspace"), json.dumps(body), {
                "Authorization": f"Bearer {self.tokens[name]}", "Content-Type": "application/json",
            })
        finally:
            connection.close()
        expected = {"revision": body["revision"] + 1, "files": body["files"]}
        deadline = monotonic() + 10
        while True:
            status, latest = self.api(name)
            assert status == 200
            if latest == expected:
                return expected
            assert latest["revision"] == body["revision"] and monotonic() < deadline
            sleep(.05)

    def save(self, name):
        assert self.api(name) == (200, {"revision": 0, "files": {}})
        path = route(name, "workspace")
        documents = {file: f"{name} synthetic fixture for {file}\n한글 항목." for file in FILES}
        start = {"revision": 0, "files": documents}
        for token in (None, self.tokens[FOREIGN], self.tokens[next(other for other in NAMES if other != name)]):
            assert call(self.args.port, "GET", path, token)[0] == 401
            assert call(self.args.port, "PUT", path, token, start)[0] == 401
        for invalid in ({"revision": True, "files": {}},
                        {"revision": 0, "files": {"other.md": "unmanaged"}},
                        {"revision": 0, "files": {}, "extra": True}):
            assert self.api(name, "PUT", invalid)[0] == 400
        assert self.api(name, "PUT", {"revision": 0, "files": {"USER.md": "한" * 22_000}})[0] == 400
        oversized = HTTPConnection("127.0.0.1", self.args.port, timeout=5)
        try:
            oversized.request("PUT", path, headers={"Authorization": f"Bearer {self.tokens[name]}",
                                                    "Content-Type": "application/json",
                                                    "Content-Length": str(MAX_WORKSPACE_REQUEST + 1)})
            assert oversized.getresponse().status == 413
        finally:
            oversized.close()
        assert call(self.args.port, "GET", path + "?revision=0", self.tokens[name])[0] == 400
        assert call(self.args.port, "GET", route("studio/unknown", "workspace"), self.tokens[name])[0] == 401

        assert self.api(name, "PUT", start) == (200, {"revision": 1, "files": documents})
        barrier = Barrier(2, timeout=5)

        def race(candidate):
            barrier.wait()
            return self.api(name, "PUT", {"revision": 1, "files": candidate})

        contenders = [documents | {"USER.md": f"Concurrent candidate {index}."} for index in (1, 2)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(race, contenders))
        assert sorted(code for code, _ in replies) == [200, 409], replies
        winner, = (body for code, body in replies if code == 200)
        assert winner["revision"] == 2 and winner["files"] in contenders
        assert self.api(name) == (200, winner)

        replaced = {key: text for key, text in documents.items() if key != "SOUL.md"}
        replaced["MEMORY.md"] = ""
        lost = {"revision": 2, "files": replaced}
        after = self.lost_response(name, lost)
        assert self.api(name, "PUT", lost) == (409, {"status": "conflict"})
        assert self.api(name) == (200, after)
        return after

    def layout(self, shared, origin, provider):
        layout = "shared" if shared else "standalone"
        first = randbits(60) + 1
        members = {name: first + i for i, name in enumerate((*NAMES, FOREIGN))}
        snapshots = {}
        groups = [(*NAMES, FOREIGN)] if shared else [(name,) for name in NAMES]
        for group in groups:
            bindings = {name: members[name] for name in group}
            selected = [name for name in group if name in NAMES]
            label = f"{layout}-{selected[0].split('/')[1]}"
            with self.service(bindings, origin, provider, label + "-write"):
                for name in selected:
                    snapshots[name] = self.save(name)
                if shared:
                    assert self.api(FOREIGN) == (200, {"revision": 0, "files": {}})
            with self.service(bindings, origin, provider, label + "-restart"):
                for name in selected:
                    assert self.api(name) == (200, snapshots[name])
        for name, snapshot in snapshots.items():
            repository = self.repository(members[name])
            assert repository.read_workspace() == snapshot
            assert repository.head() == 0
        print(f"{self.backend}/{layout}: scoped five files, one CAS winner, response loss and exact restart")
        return snapshots

    def managed_write(self, origin):
        name = NAMES[0]
        member = randbits(60) + 1
        prompt = "Write the synthetic managed workspace note."
        text = "A native tool changed this managed document."

        def respond(request):
            rows = request["messages"]
            assert [row["content"] for row in rows if row["role"] == "user"] == [prompt]
            results = [row for row in rows if row["role"] == "tool"]
            if not results:
                return tool_call("managed-workspace-cas", "write_file", {"path": "USER.md", "content": text})
            result, = results
            assert result["tool_call_id"] == "managed-workspace-cas"
            assert result["content"].startswith(f"Successfully wrote {len(text)} characters to ")
            return completion("The managed workspace note was saved.")

        with model_fixture(respond) as (provider, requests), self.service({name: member}, origin, provider, "managed"):
            assert self.api(name) == (200, {"revision": 0, "files": {}})
            request_id = token_hex(16)
            state, result = call(self.args.port, "POST", route(name, "execute"), self.tokens[name],
                                 {"requestId": request_id, "throughTurn": 0, "message": prompt})
            deadline = monotonic() + 30
            while state == 503:
                assert monotonic() < deadline
                sleep(.05)
                state, result = call(self.args.port, "GET", route(name, f"turns/{request_id}?turn=1"), self.tokens[name])
            assert state == 200 and result["status"] == "accepted"
            assert result["messages"][-1]["content"] == "The managed workspace note was saved."
            assert len(requests) == 2
            assert self.api(name, "PUT", {"revision": 0, "files": {"USER.md": "Stale editor draft."}}) == (
                409, {"status": "conflict"})
            assert self.api(name) == (200, {"revision": 1, "files": {"USER.md": text}})
        print(f"{self.backend}: a real native workspace write fenced the stale public snapshot")

    def run(self):
        def unexpected_model(_):
            raise AssertionError("Workspace control plane unexpectedly invoked the model")

        with unused_actionbase() as (poison, calls):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poison
            with model_fixture(unexpected_model) as (provider, requests):
                solo = self.layout(False, origin, provider)
                assert self.layout(True, origin, provider) == solo
                assert not requests
            self.managed_write(origin)
            assert not calls
            return solo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    args = parser.parse_args()
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="agent-workspace-contract-") as directory:
        results = []
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            results.append(WorkspaceContract(args, backend, logs).run())
        assert all(result == results[0] for result in results)
    print("Agent workspace service contract passed.")


if __name__ == "__main__":
    main()
