#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify same-owner scoped keyed memory CRUD on independent storage authorities."""

import argparse
from datetime import datetime
import os
from pathlib import Path
from secrets import randbits
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

from owner_agents import Contract, FOREIGN, NAMES, call, model_fixture, route, unused_actionbase

KEY = "same-user-notes 한글"


def timestamps(row):
    assert row.keys() == {"key", "content", "category", "createdAt", "updatedAt"}
    return tuple(datetime.fromisoformat(row[field].replace("Z", "+00:00"))
                 for field in ("createdAt", "updatedAt"))


class MemoryContract(Contract):
    def __init__(self, args, backend, logs):
        super().__init__(args, backend, logs, ())

    def api(self, name, method="GET", body=None, **query):
        return call(self.args.port, method, route(name, "memories") + ("?" + urlencode(query) if query else ""),
                    self.tokens[name], body)

    def put(self, name, content, *, key=KEY, category=None):
        body = {"key": key, "content": content}
        if category is not None:
            body["category"] = category
        status, row = self.api(name, "POST", body)
        assert status == 200 and (row["key"], row["content"], row["category"]) == (key, content, category or "core")
        created, updated = timestamps(row)
        assert created <= updated
        return row

    def negatives(self, name):
        path = route(name, "memories")
        for token in (None, self.tokens[FOREIGN], self.tokens[next(other for other in NAMES if other != name)]):
            assert call(self.args.port, "GET", path, token)[0] == 401
            assert call(self.args.port, "POST", path, token, {"key": KEY, "content": "Foreign write"})[0] == 401
            assert call(self.args.port, "DELETE", path, token, {"key": KEY})[0] == 401
        credentials = self.tokens[name]
        assert call(self.args.port, "GET", route("studio/unconfigured", "memories"), credentials)[0] == 401
        for suffix in ("?runtime=zeroclaw", "?limit=1&limit=2", "?query=%GZ", "?query=%FF",
                       "?limit=101", "?key=some&limit=1", "?query=" + "a" * 1025):
            assert call(self.args.port, "GET", path + suffix, credentials)[0] == 400, suffix[:45]
        for invalid in ({"key": "", "content": "not stored"}, {"key": "p|reserved", "content": "not stored"},
                        {"key": "한" * 86, "content": "not stored"}, {"key": KEY, "content": "한" * 5462},
                        {"key": KEY, "content": "not stored", "runtime": "zeroclaw"}):
            assert self.api(name, "POST", invalid)[0] == 400
        assert self.api(name, "POST", {"key": KEY, "content": "not stored"}, limit=1)[0] == 400
        assert self.api(name, "DELETE", {"key": KEY, "category": "not applicable"})[0] == 400

    def layout(self, shared, origin, provider):
        layout = "shared" if shared else "standalone"
        first = randbits(60) + 1
        members = {name: first + index for index, name in enumerate((*NAMES, FOREIGN))}
        snapshots = {}
        groups = [(*NAMES, FOREIGN)] if shared else [(name,) for name in NAMES]
        for group in groups:
            bindings = {name: members[name] for name in group}
            selected = [name for name in group if name in NAMES]
            tag = f"{layout}-{selected[0].split('/')[1]}"
            with self.service(bindings, origin, provider, tag + "-create"):
                if shared:
                    foreign = self.put(FOREIGN, "Independent owner value.")
                records = {}
                for name in selected:
                    assert self.api(name, key=KEY) == (200, {"memories": []})
                    self.negatives(name)
                    first_value = self.put(name, f"{name} original Unicode 메모.", category=None)
                    second_key = self.put(name, f"{name} retained secondary.", key="secondary")
                    updated = self.put(name, f"{name} replacement Unicode 메모.", category="fixture")
                    assert timestamps(updated)[0] == timestamps(first_value)[0]
                    assert timestamps(updated)[1] > timestamps(first_value)[1]
                    assert self.api(name, key=KEY) == (200, {"memories": [updated]})
                    assert self.api(name, query="original") == (200, {"memories": []})
                    assert self.api(name, query="FIXTURE", limit=1) == (200, {"memories": [updated]})
                    assert self.api(name, limit=0) == (200, {"memories": []})
                    assert self.api(name) == (200, {"memories": [updated, second_key]})
                    records[name] = (updated, second_key)
            with self.service(bindings, origin, provider, tag + "-delete"):
                for name, (updated, second) in records.items():
                    assert self.api(name) == (200, {"memories": [updated, second]})
                    for other, (own, _) in records.items():
                        if other != name and other not in snapshots:
                            assert self.api(other, key=KEY) == (200, {"memories": [own]})
                    assert self.api(name, "DELETE", {"key": KEY}) == (200, {"removed": True})
                    assert self.api(name, "DELETE", {"key": KEY}) == (200, {"removed": False})
                    assert self.api(name, key=KEY) == (200, {"memories": []})
                    assert self.api(name) == (200, {"memories": [second]})
                    snapshots[name] = {field: value for field, value in second.items() if field not in ("createdAt", "updatedAt")}
                if shared:
                    assert self.api(FOREIGN, key=KEY) == (200, {"memories": [foreign]})
        for name, snapshot in snapshots.items():
            repo = self.repository(members[name])
            rows = repo.recall_memory({"runtime": "nanobot"})["memories"]
            assert len(rows) == 1 and all(rows[0][field] == value for field, value in snapshot.items())
            assert repo.head() == 0
        print(f"{self.backend}/{layout}: scoped create, replace, search, exact read, restart, delete")
        return snapshots

    def run(self):
        def unexpected_model(_):
            raise AssertionError("Keyed memory control plane unexpectedly invoked the model")

        with model_fixture(unexpected_model) as (provider, calls), unused_actionbase() as (poison, requests):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poison
            solo = self.layout(False, origin, provider)
            assert self.layout(True, origin, provider) == solo
            assert not calls and not requests
            return solo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    args = parser.parse_args()
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="agent-memories-contract-") as directory:
        results = []
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            results.append(MemoryContract(args, backend, logs).run())
        assert all(result == results[0] for result in results)
    print("Agent keyed memory service contract passed.")


if __name__ == "__main__":
    main()
