#!/usr/bin/env python3
"""Check basic mutable v3 EDGE creation, INSERT and point reads."""

import argparse
import sys
from urllib.parse import urlencode
from uuid import uuid4

from immutable_edge import Contract, expect

TABLE = "plain_edges"
SCHEMA = {
    "type": "EDGE",
    "source": {"type": "long", "comment": "source ID"},
    "target": {"type": "string", "comment": "target ID"},
    "direction": "BOTH",
    "properties": [
        {"name": "note", "type": "string", "comment": "optional text", "nullable": True},
        {"name": "score", "type": "int", "comment": "int score", "nullable": False},
    ],
}


def mutation(source, target, version, properties, kind="INSERT"):
    return {
        "type": kind,
        "edge": {"source": source, "target": target, "version": version, "properties": properties},
    }


def result(source, target, status, count=1):
    return {"source": source, "target": target, "status": status, "count": count}


def row(source, target, version, score, note=None):
    return {
        "source": source, "target": target, "version": version,
        "properties": {"score": score, "note": note}, "context": {},
    }


class MutableEdgeContract(Contract):
    def __init__(self, base_url, database, authorization, reference):
        super().__init__(base_url, database, authorization)
        self.table = f"{self.tables}/{TABLE}"
        self.edges = f"{self.table}/edges"
        self.reference = reference

    def assert_descriptor(self, descriptor):
        expect(descriptor["type"], "edge", "table discriminator")
        expect(descriptor["table"], TABLE, "table name")
        expect(descriptor["database"], self.database, "database name")
        expect(descriptor["active"], True, "active table")
        expect(descriptor["mode"], "SYNC", "table mutation mode")
        expect(descriptor["storage"], f"datastore://{self.database}/{TABLE}", "table storage")
        expect(
            descriptor["schema"], {**SCHEMA, "type": "edge", "indexes": [], "groups": [], "caches": []},
            "plain mutable edge schema",
        )

    def mutate(self, mutations, expected=None, status=200):
        response = self.request("POST", self.edges, expected_status=status, body={"mutations": mutations})
        if status == 200:
            expect(response, {"results": expected}, "mutation results")

    def point(self, sources, targets, expected, method="GET", suffix=None):
        if method == "POST":
            response = self.request(
                "POST", self.edges + "/get", body={"source": sources, "target": targets},
            )
        else:
            query = suffix if suffix is not None else urlencode(
                {"source": sources, "target": targets}, doseq=True,
            )
            response = self.request("GET", self.edges + "/get?" + query)
        expect(
            response,
            {
                "edges": expected, "count": len(expected), "total": len(expected),
                "offset": None, "hasNext": False, "context": {},
            },
            f"{method} point response for {sources!r} × {targets!r}",
        )

    def seed(self):
        self.request(
            "POST", "/graph/v3/databases",
            body={"database": self.database, "comment": "Mutable edge HTTP contract"},
        )
        spec = {**self.table_request(name=TABLE), "schema": SCHEMA}
        self.assert_descriptor(self.request("POST", self.tables, body=spec))
        invalid_endpoint = {
            **self.table_request(name="invalid_int_endpoint"),
            "schema": {**SCHEMA, "source": {"type": "int", "comment": ""}},
        }
        self.request("POST", self.tables, expected_status=400, body=invalid_endpoint)

        initial = mutation(2, "b", 100, {"score": 1, "note": "initial"})
        self.mutate(
            [
                initial, mutation(10, "a", 101, {"score": 2}),
                mutation(2, "a", 102, {"score": 3, "note": None}),
                mutation(10, "b", 103, {"score": 4, "unknown": "ignored"}),
            ],
            [result(source, target, "CREATED") for source in (10, 2) for target in ("a", "b")],
        )
        self.mutate([initial], [result(2, "b", "IDLE")])
        self.point([2], ["b"], [row(2, "b", 100, 1, "initial")])

        same_version = mutation(2, "b", 100, {"score": 9, "note": "same version change"})
        self.mutate([same_version], [result(2, "b", "UPDATED")])
        self.point([2], ["b"], [row(2, "b", 100, 9, "same version change")])

        self.mutate([mutation(2, "b", 99, {"score": 999, "note": "older"})], [result(2, "b", "IDLE")])
        self.point([2], ["b"], [row(2, "b", 100, 9, "same version change")])

        newer = mutation(2, "b", 110, {"score": 19})
        self.mutate([newer], [result(2, "b", "UPDATED")])
        self.mutate([newer], [result(2, "b", "IDLE")])
        self.point([2], ["b"], [row(2, "b", 110, 19)])
        self.mutate([mutation(2, "b", 111, {"score": 19})], [result(2, "b", "UPDATED")])

        self.mutate(
            [mutation("3", 42, 120, {"score": "13", "note": 100})],
            [result(3, "42", "CREATED")],
        )
        repeated = [mutation(source, "dup", 130, {"score": 7}) for source in (4, "4")]
        self.mutate(repeated, [result(4, "dup", "CREATED", 2)])
        self.mutate(repeated, [result(4, "dup", "IDLE", 2)])
        self.mutate([], [])

        for invalid in (
            mutation("bad", "rejected_source", 200, {"score": 1}),
            mutation(5, "missing_score", 200, {}),
            mutation(5, "null_score", 200, {"score": None}),
            mutation(5, "invalid_score", 200, {"score": "invalid"}),
        ):
            self.mutate([mutation(5, "whole_batch_rejected", 200, {"score": 7}), invalid], status=400)
        if not self.reference:
            self.mutate([mutation(2, "b", 200, {"score": 200}, "UPDATE")], status=400)
            self.mutate([mutation(2, "b", 200, {"score": 200}, "DELETE")], status=400)

    def verify(self):
        self.assert_descriptor(self.request("GET", self.table))
        a = row(2, "a", 102, 3)
        b = row(2, "b", 111, 19)
        c = row(10, "a", 101, 2)
        d = row(10, "b", 103, 4)
        for method in ("GET", "POST"):
            self.point([2, 10], ["b", "a"], [b, a, d, c], method=method)
            self.point([10, 2, 10], ["a", "b", "a"], [c, d, a, b], method=method)
            self.point([99, 2], ["missing", "a"], [a], method=method)
            self.point([5], ["whole_batch_rejected"], [], method=method)
        self.point([2, 10], ["b", "a"], [b, a, d, c], suffix="source=2,10&target=b,a")
        self.point([2], ["a"], [a], suffix="source%5B%5D=2&target%5B%5D=a")
        self.point([2, 10], ["b"], [b, d], suffix="source%5B0%5D=2&source%5B1%5D=10&target%5B0%5D=b")
        self.point([], ["a"], [], suffix="source=&target=a")
        self.point([], ["a"], [], method="POST")
        self.point([2], [], [], method="POST")
        self.point([3], [42], [row(3, "42", 120, 13, "100")], method="POST")
        self.point([4], ["dup"], [row(4, "dup", 130, 7)], method="POST")
        self.verify_invalid()

    def verify_invalid(self):
        for query in ("source=2", "target=a", "source=bad&target=a",
                      "source%5B%5D=2&source%5B%5D=10&target=a",
                      "source=2&target=a&ranges=score:eq:3", "source=2&target=a&features=total"):
            self.request("GET", self.edges + "/get?" + query, expected_status=400)
        invalid_bodies = ({"source": ["bad"], "target": ["a"]}, {"source": [2]}, {"source": 2, "target": "a"})
        for body in invalid_bodies:
            self.request("POST", self.edges + "/get", body=body, expected_status=400)
        if not self.reference:
            self.request("POST", self.edges + "/get", body={"source": [None], "target": ["a"]},
                         expected_status=400)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--database", help="Unique fixture database, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    parser.add_argument("--reference", action="store_true",
                        help="Check shared behavior and skip Agent Store-only rejections")
    args = parser.parse_args()
    if args.command == "verify" and not args.database:
        parser.error("verify requires --database")
    database = args.database or f"mutable_{uuid4().hex[:12]}"
    contract = MutableEdgeContract(args.base_url, database, args.authorization, args.reference)
    try:
        if args.command in ("check", "seed"):
            contract.seed()
        if args.command in ("check", "verify"):
            contract.verify()
    except (AssertionError, KeyError, TypeError, ValueError, OSError) as error:
        print(f"{args.command} failed for {database}: {error}", file=sys.stderr)
        return 1
    print(database)
    return 0


if __name__ == "__main__":
    sys.exit(main())
