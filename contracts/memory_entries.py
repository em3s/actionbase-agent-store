#!/usr/bin/env python3
"""Check managed memory rows, additive schema upgrade, and persistence across restart."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
from threading import Barrier
from urllib.error import URLError
from urllib.parse import urlencode
from uuid import uuid4

from immutable_edge import Contract, expect
from kafka_relay import eventually


TABLE = "/graph/v3/databases/agent_store/tables/memory_entries"
WORKSPACE = "/agent-store/v1/workspaces/1001"
KEY = "project:launch+한글"
CONTENT = "The cobalt 🌱 folder.\r\nExact trailing spaces  "
OTHER_CONTENT = "A separately scoped note."
OLD_WORKSPACE = {"revision": 1, "files": {"MEMORY.md": "Preserve this before schema upgrade."}}
FIELDS = {
    "runtime": "string", "key": "string", "content": "string", "category": "string",
    "created_at": "string", "updated_at": "string",
}


class MemoryContract(Contract):
    def __init__(self, url):
        super().__init__(url, "", None)

    def memory(self, method, *, member=1001, runtime="zeroclaw", status=200, body=None, **params):
        query = urlencode({"runtime": runtime, **params})
        return self.request(method, f"/agent-store/v1/memories/{member}?{query}", expected_status=status, body=body)

    def store(self, key, content, *, category=None, member=1001, runtime="zeroclaw"):
        body = {"key": key, "content": content}
        if category is not None:
            body["category"] = category
        return self.memory("POST", member=member, runtime=runtime, body=body)

    def find(self, **params):
        return self.memory("GET", **params)["memories"]

    def graph(self, member, runtime, key, entries):
        query = urlencode({"source": member, "target": f"{runtime}:{key}"})
        result = self.request("GET", f"{TABLE}/edges/get?{query}")
        expected = [
            {"source": member, "target": f"{runtime}:{key}", "version": version, "context": {},
             "properties": {"runtime": runtime, "key": record["key"], "content": record["content"],
                            "category": record["category"], "created_at": record["createdAt"],
                            "updated_at": record["updatedAt"]}}
            for version, record in entries
        ]
        expect(result["edges"], expected, "native v3 memory row")

    def prepare(self):
        descriptor = self.request("GET", TABLE)
        expect(descriptor["storage"], "datastore://agent_store/memory_entries", "managed memory storage")
        schema = descriptor["schema"]
        expect(schema["type"], "edge", "managed memory v3 type")
        expect({field["name"]: field["type"] for field in schema["properties"]}, FIELDS, "typed v3 properties")
        expect(self.find(), [], "new memory scope")
        original = self.store(KEY, CONTENT)
        expect({name: original[name] for name in ("key", "content", "category")},
               {"key": KEY, "content": CONTENT, "category": "core"}, "default category and exact input")
        expect(original["createdAt"], original["updatedAt"], "initial timestamps")
        self.graph(1001, "zeroclaw", KEY, [(1, original)])

        other_member = self.store(KEY, OTHER_CONTENT, member=1002)
        other_runtime = self.store(KEY, OTHER_CONTENT, runtime="pico")
        sibling = self.store("sibling", "COBALT sibling", category="daily")
        updated = self.store(KEY, "Updated note.", category="project/custom")
        expect(updated["createdAt"], original["createdAt"], "upsert preserves creation timestamp")
        if updated["updatedAt"] == original["updatedAt"]:
            raise AssertionError("Upsert did not advance the update timestamp")
        self.graph(1001, "zeroclaw", KEY, [(2, updated)])
        expect(self.find(query="*"), [updated, sibling], "recent sorted by update time")
        expect(self.find(query="cobalt"), [sibling], "case-insensitive literal search sees overwritten content")
        expect(self.find(query="LAUNCH"), [updated], "keyword search can find a key")
        expect(self.find(since=sibling["createdAt"]), [sibling], "inclusive creation-time lower bound")
        expect(self.find(until=original["createdAt"]), [updated], "inclusive creation-time upper bound")
        expect(self.find(limit=1), [updated], "bounded recent recall")
        expect(self.find(limit=0), [], "zero recall limit")

        for params in [
            {"runtime": "bad:runtime"}, {"limit": -1}, {"limit": 101}, {"query": "x" * 1025},
            {"since": "2026-01-01T12:00Z"}, {"until": "2026-02-31T00:00:00Z"},
            {"since": original["createdAt"], "until": original["createdAt"]},
        ]:
            self.memory("GET", status=400, **params)
        for body in [
            {"key": "p|private", "content": "reject"},
            {"key": "한" * 86, "content": "reject"},
            {"key": "large", "content": "한" * 5462},
            {"key": "bad-content", "content": None},
            {"key": "bad-category", "content": "", "category": None},
            {"key": "extra", "content": "", "extra": "field"},
        ]:
            self.memory("POST", status=400, body=body)
        self.request("DELETE", TABLE, expected_status=403)
        self.request("POST", TABLE + "/edges/sync", expected_status=403, body={"mutations": []})
        expect(self.find(), [updated, sibling], "validation leaves rows untouched")
        return updated, sibling, other_member, other_runtime

    def verify(self, entries):
        updated, sibling, other_member, other_runtime = entries
        expect(self.find(), [updated, sibling], "durable same-member recall")
        expect(self.find(member=1002), [other_member], "member isolation")
        expect(self.find(runtime="pico"), [other_runtime], "runtime isolation")
        expect(self.find(member=1003), [], "unrelated member has no memories")

    def delete(self, entries):
        _, sibling, other_member, other_runtime = entries
        start = Barrier(2, timeout=5)

        def forget():
            start.wait()
            return self.memory("DELETE", key=KEY)["removed"]

        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(forget) for _ in range(2)]
            expect(sorted(task.result() for task in pending), [False, True], "one exact delete")
        self.graph(1001, "zeroclaw", KEY, [])
        expect(self.find(), [sibling], "deleting one key preserves the sibling")
        expect(self.find(member=1002), [other_member], "delete preserves other member")
        expect(self.find(runtime="pico"), [other_runtime], "delete preserves other runtime")

    def verify_deleted(self, entries):
        _, sibling, other_member, other_runtime = entries
        expect(self.find(), [sibling], "deletion survives restart")
        self.graph(1001, "zeroclaw", KEY, [])
        expect(self.memory("DELETE", key=KEY), {"removed": False}, "repeat delete remains absent")
        expect(self.find(member=1002), [other_member], "isolated member survives restart")
        expect(self.find(runtime="pico"), [other_runtime], "isolated runtime survives restart")


@contextmanager
def serve(launcher, port, env, log):
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
    contract = MemoryContract(f"http://127.0.0.1:{port}")
    with log.open("wb") as output:
        process = subprocess.Popen([str(launcher)], env=env, stdout=output, stderr=output)
        try:
            def ready():
                if process.poll() is not None:
                    raise AssertionError(f"Agent Store stopped before readiness; see {log}")
                try:
                    return contract.request("GET", "/health") == {"status": "UP"}
                except (URLError, TimeoutError):
                    return False
            eventually("Agent Store readiness", ready)
            yield contract
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("redis", "slatedb"), required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--previous-server", type=Path, help="Schema-v1 launcher for the additive upgrade check")
    args = parser.parse_args()
    run_id = f"memory-contract-{uuid4().hex}"
    env = {name: value for name, value in os.environ.items()
           if not name.startswith("ACTIONBASE_AGENT_STORE_KAFKA_") and
           name not in ("ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI",
                        "ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED")}
    env.update(
        ACTIONBASE_AGENT_STORE_STORAGE=args.backend,
        ACTIONBASE_AGENT_STORE_HOST="127.0.0.1",
        ACTIONBASE_AGENT_STORE_PORT=str(args.port),
        ACTIONBASE_AGENT_STORE_REDIS_KEYSPACE=run_id,
        ACTIONBASE_AGENT_STORE_SLATE_PATH=run_id,
    )
    with TemporaryDirectory(prefix="agent-store-memory-contract-") as directory:
        logs = Path(directory)
        if args.previous_server:
            with serve(args.previous_server, args.port, env, logs / "previous.log") as previous:
                previous.request("GET", TABLE, expected_status=404)
                expect(previous.request("PUT", WORKSPACE, body={"revision": 0, "files": OLD_WORKSPACE["files"]}),
                       OLD_WORKSPACE, "preexisting schema-v1 workspace")
        with serve(args.server, args.port, env, logs / "write.log") as contract:
            if args.previous_server:
                expect(contract.request("GET", WORKSPACE), OLD_WORKSPACE, "schema migration preserves workspace")
            entries = contract.prepare()
        with serve(args.server, args.port, env, logs / "read.log") as contract:
            contract.verify(entries)
            contract.delete(entries)
        with serve(args.server, args.port, env, logs / "deleted.log") as contract:
            contract.verify_deleted(entries)
    print(f"Managed memory contract passed on {args.backend}: typed row, recall, isolation, delete, and restart")


if __name__ == "__main__":
    main()
