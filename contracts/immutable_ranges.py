#!/usr/bin/env python3
"""Check typed range bounds and pagination on immutable-edge indexes."""

import argparse
import sys
from urllib.parse import urlencode
from uuid import uuid4

from immutable_edge import Contract, expect

INDEX = "range_idx"
SCHEMAS = {
    "single_rank": (("rank", "ASC"),),
    "group_asc": (("group_key", "ASC"), ("rank", "ASC")),
    "group_desc": (("group_key", "ASC"), ("rank", "DESC")),
    "group_tag": (("group_key", "ASC"), ("tag", "ASC")),
    "group_tag_desc": (("group_key", "ASC"), ("tag", "DESC")),
}
ROWS = (
    ("a_low", "a", -2, "a"),
    ("a_one", "a", 1, "aa"),
    ("a_tie_a", "a", 2, "ab"),
    ("a_tie_b", "a", 2, "b"),
    ("a_high", "a", 4, "z"),
    ("b_low", "b", 1, "a"),
    ("b_high", "b", 4, "b"),
    ("empty", "", 0, ""),
    ("nullable", "a", None, "?"),
)


class ImmutableRangeContract(Contract):
    def __init__(self, base_url, database, authorization, reference):
        super().__init__(base_url, database, authorization)
        self.reference = reference

    def seed(self):
        self.request(
            "POST", "/graph/v3/databases",
            body={"database": self.database, "comment": "Immutable index range contract"},
        )
        for table, fields in SCHEMAS.items():
            spec = self.table_request(name=table)
            spec["schema"]["properties"] = [
                {"name": "group_key", "type": "string", "comment": "", "nullable": False},
                {"name": "rank", "type": "int", "comment": "", "nullable": True},
                {"name": "tag", "type": "string", "comment": "", "nullable": False},
            ]
            spec["schema"]["indexes"] = [
                {"index": INDEX, "fields": [{"field": field, "order": order} for field, order in fields]}
            ]
            self.request("POST", self.tables, body=spec)
            mutations = [
                {
                    "type": "INSERT",
                    "edge": {
                        "source": 1, "target": target, "version": version,
                        "properties": {"group_key": group, "rank": rank, "tag": tag},
                    },
                }
                for version, (target, group, rank, tag) in enumerate(ROWS, 1000)
            ]
            result = self.request("POST", f"{self.tables}/{table}/edges", body={"mutations": mutations})
            expect(
                sorted((entry["target"], entry["status"]) for entry in result["results"]),
                sorted((target, "CREATED") for target, *_ in ROWS),
                f"seeded immutable edges in {table}",
            )

    def scan(self, table, ranges, expected=None, *, start=1, limit=20, offset=None, status=200, has_next=False):
        query = {"start": start, "direction": "OUT", "limit": limit}
        if ranges is not None:
            query["ranges"] = ranges
        if offset is not None:
            query["offset"] = offset
        response = self.request(
            "GET", f"{self.tables}/{table}/edges/scan/{INDEX}?{urlencode(query)}",
            expected_status=status,
        )
        if status != 200:
            return None
        case = f"{table} ranges {ranges!r}"
        expect([edge["target"] for edge in response["edges"]], expected, f"{case} ordered targets")
        expect(response["count"], len(expected), f"{case} count")
        expect(response["total"], -1, f"{case} total sentinel")
        expect(response["hasNext"], has_next, f"{case} page continuation")
        cursor = response["offset"]
        if has_next:
            if not isinstance(cursor, str) or not cursor:
                raise AssertionError(f"{case} continuation requires a nonempty opaque cursor")
        else:
            expect(cursor, None, f"{case} terminal cursor")
        return cursor

    def verify_single(self):
        cases = (
            ("rank:lte:2", ["nullable", "a_low", "empty", "a_one", "b_low", "a_tie_a", "a_tie_b"]),
            ("rank:eq:2", ["a_tie_a", "a_tie_b"]),
            ("rank:eq:2;rank:eq:2", ["a_tie_a", "a_tie_b"]),
            ("rank:lt:2", ["nullable", "a_low", "empty", "a_one", "b_low"]),
            ("rank:gte:2", ["a_tie_a", "a_tie_b", "a_high", "b_high"]),
            ("rank:gt:2", ["a_high", "b_high"]),
            ("rank:bt:1,2", ["a_one", "b_low", "a_tie_a", "a_tie_b"]),
            ("rank:bt:2,2", ["a_tie_a", "a_tie_b"]),
            ("rank:eq:-2", ["a_low"]),
            ("rank:eq:3", []),
        )
        for ranges, targets in cases:
            self.scan("single_rank", ranges, targets)

    def verify_composite(self):
        cases = (
            ("group_key:eq:a",
             ["nullable", "a_low", "a_one", "a_tie_a", "a_tie_b", "a_high"],
             ["a_high", "a_tie_a", "a_tie_b", "a_one", "a_low", "nullable"]),
            ("group_key:eq:a;rank:lte:2",
             ["nullable", "a_low", "a_one", "a_tie_a", "a_tie_b"],
             ["a_tie_a", "a_tie_b", "a_one", "a_low", "nullable"]),
            ("group_key:eq:a;rank:lt:2", ["nullable", "a_low", "a_one"], ["a_one", "a_low", "nullable"]),
            ("group_key:eq:a;rank:gte:2", ["a_tie_a", "a_tie_b", "a_high"], ["a_high", "a_tie_a", "a_tie_b"]),
            ("group_key:eq:a;rank:gt:2", ["a_high"], ["a_high"]),
            ("group_key:eq:a;rank:eq:2", ["a_tie_a", "a_tie_b"], ["a_tie_a", "a_tie_b"]),
            ("group_key:eq:a;rank:eq:2;rank:eq:2", ["a_tie_a", "a_tie_b"], ["a_tie_a", "a_tie_b"]),
            ("group_key:eq:a;rank:bt:1,2", ["a_one", "a_tie_a", "a_tie_b"], ["a_tie_a", "a_tie_b", "a_one"]),
        )
        for ranges, ascending, descending in cases:
            self.scan("group_asc", ranges, ascending)
            self.scan("group_desc", ranges, descending)
        for ranges, ascending, descending in (
            ("group_key:eq:a;tag:bt:a,b",
             ["a_low", "a_one", "a_tie_a", "a_tie_b"], ["a_tie_b", "a_tie_a", "a_one", "a_low"]),
            ("group_key:eq:a;tag:lt:b",
             ["nullable", "a_low", "a_one", "a_tie_a"], ["a_tie_a", "a_one", "a_low", "nullable"]),
            ("group_key:eq:a;tag:gte:aa",
             ["a_one", "a_tie_a", "a_tie_b", "a_high"], ["a_high", "a_tie_b", "a_tie_a", "a_one"]),
            ("group_key:eq:;tag:eq:", ["empty"], ["empty"]),
        ):
            self.scan("group_tag", ranges, ascending)
            self.scan("group_tag_desc", ranges, descending)

    def verify_cursor(self):
        bounds = "group_key:eq:a;rank:bt:1,2"
        cursor = self.scan("group_asc", bounds, ["a_one", "a_tie_a"], limit=2, has_next=True)
        self.scan("group_asc", bounds, ["a_tie_b"], limit=2, offset=cursor)
        cursor = self.scan("group_desc", bounds, ["a_tie_a"], limit=1, has_next=True)
        cursor = self.scan("group_desc", bounds, ["a_tie_b"], limit=1, offset=cursor, has_next=True)
        self.scan("group_desc", bounds, ["a_one"], limit=1, offset=cursor)

    def verify_bounded_cursor(self):
        cursor = self.scan("single_rank", "rank:bt:1,2", ["a_one"], limit=1, has_next=True)
        self.scan("single_rank", "rank:gte:4", ["a_high", "b_high"], offset=cursor)
        self.scan("single_rank", "rank:eq:-2", [], offset=cursor)
        self.scan("single_rank", "rank:bt:1,2", start=2, offset=cursor, status=400)
        self.scan("group_asc", "group_key:eq:a", offset=cursor, status=400)

        bounds = "group_key:eq:a;rank:bt:1,2"
        cursor = self.scan("group_asc", bounds, ["a_one"], limit=1, has_next=True)
        self.scan("group_asc", "group_key:eq:b", ["b_low", "b_high"], offset=cursor)

    def verify_invalid(self):
        for ranges in (
            "", "rank", "rank:eq", "rank:eq:", "rank:eq:null", "rank:eq:abc",
            "rank:eq: 2 ", "rank:eq:2:extra", "rank:eq:2;", ";rank:eq:2",
            "rank:foo:2", "rank:LTE:2", "rank:in:1,2", "rank:bt:1",
            "rank:bt:1,2,4", "rank:bt:4,1", "unknown:eq:2",
            "rank:eq:2;rank:lte:2",
        ):
            self.scan("single_rank", ranges, status=400)
        for ranges in (
            "rank:eq:2", "rank:eq:2;group_key:eq:a", "group_key:gte:a;rank:gte:2",
            "group_key:eq:a;rank:bt:2,1", "group_key:eq:a;rank:eq:2;rank:gte:1",
        ):
            self.scan("group_asc", ranges, status=400)
            self.scan("group_desc", ranges, status=400)
        self.scan("group_tag", "group_key:eq:a;tag:bt:b,a", status=400)

    def verify(self):
        self.verify_single()
        self.verify_composite()
        self.verify_cursor()
        if not self.reference:
            self.verify_bounded_cursor()
            self.verify_invalid()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--database", help="Unique fixture database, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    parser.add_argument("--reference", action="store_true", help="Check only shared valid input behavior")
    args = parser.parse_args()
    if args.command == "verify" and not args.database:
        parser.error("verify requires --database")
    database = args.database or f"ranges_{uuid4().hex[:12]}"
    contract = ImmutableRangeContract(args.base_url, database, args.authorization, args.reference)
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
