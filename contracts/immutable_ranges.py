#!/usr/bin/env python3
"""Check typed range bounds, pagination, and deletion on immutable-edge indexes."""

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
DELETE_SCHEMAS = {"delete_asc": SCHEMAS["group_asc"], "delete_desc": SCHEMAS["group_desc"]}
DELETE_ALIAS = "delete_alias"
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
        for table, fields in (SCHEMAS | DELETE_SCHEMAS).items():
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
            rows = [(1, *row) for row in ROWS]
            if table in DELETE_SCHEMAS:
                rows.append((2, "isolated", "a", 2, "separate partition"))
            mutations = [
                {
                    "type": "INSERT",
                    "edge": {
                        "source": source, "target": target, "version": version,
                        "properties": {"group_key": group, "rank": rank, "tag": tag},
                    },
                }
                for version, (source, target, group, rank, tag) in enumerate(rows, 1000)
            ]
            result = self.request("POST", f"{self.tables}/{table}/edges", body={"mutations": mutations})
            expect(
                sorted((entry["target"], entry["status"]) for entry in result["results"]),
                sorted((target, "CREATED") for _, target, *_ in rows),
                f"seeded immutable edges in {table}",
            )
        self.seed_deletions()

    def delete(self, table, query, *, deleted=0, status=200, index=INDEX):
        response = self.request(
            "DELETE", f"{self.tables}/{table}/edges/scan/{index}?{urlencode(query)}",
            expected_status=status,
        )
        if status == 200:
            expect(response, {"database": self.database, "table": table, "index": index, "deleted": deleted},
                   f"{table} range-delete response")

    def seed_deletions(self):
        self.request(
            "POST", f"/graph/v3/databases/{self.database}/aliases",
            body={"alias": DELETE_ALIAS, "table": "delete_desc", "comment": "Immutable range delete alias"},
        )
        base = {"start": 1, "direction": "OUT", "limit": 1}
        for missing in base:
            self.delete("delete_asc", {key: value for key, value in base.items() if key != missing}, status=400)
        for invalid in ("bad", 0, -1, 1001):
            self.delete("delete_asc", {**base, "limit": invalid}, status=400)
        self.delete("delete_asc", {**base, "direction": "out"}, status=400)
        self.delete("delete_asc", base, index="not_an_index", status=400)
        self.delete("missing", base, status=400)
        if not self.reference:
            self.delete("delete_asc", {**base, "ranges": ""}, status=400)

        lte = "group_key:eq:a;rank:lte:2"
        self.delete("delete_asc", {**base, "ranges": lte}, deleted=1)
        self.scan("delete_asc", lte, ["a_low", "a_one", "a_tie_a", "a_tie_b"])
        tied = "group_key:eq:a;rank:eq:2"
        self.delete("delete_asc", {**base, "ranges": tied}, deleted=1)
        self.scan("delete_asc", tied, ["a_tie_b"])
        self.delete(DELETE_ALIAS, {**base, "ranges": lte, "offset": "ignored"}, deleted=1)
        self.scan("delete_desc", tied, ["a_tie_b"])
        self.scan("delete_desc", None, ["isolated"], start=2)
        self.delete("delete_desc", {**base, "start": 2}, deleted=1)
        self.delete("delete_desc", {**base, "start": 2, "limit": 1000})
        self.delete("delete_asc", {**base, "start": "a_tie_b", "direction": "IN"})
        self.delete("delete_asc", {**base, "ranges": "group_key:eq:a;rank:eq:999"})

        self.request("PUT", f"{self.tables}/delete_asc", body={"active": False})
        self.delete("delete_asc", base, status=400)
        self.request("PUT", f"{self.tables}/delete_asc", body={"active": True})

    def verify_deletions(self):
        self.scan("delete_asc", "group_key:eq:a", ["a_low", "a_one", "a_tie_b", "a_high"])
        self.scan("delete_asc", None, ["isolated"], start=2)
        self.scan("delete_desc", "group_key:eq:a", ["a_high", "a_tie_b", "a_one", "a_low", "nullable"])
        self.scan("delete_desc", None, [], start=2)
        for table in DELETE_SCHEMAS:
            self.scan(table, "group_key:eq:b;rank:eq:4", ["b_high"])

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
        self.verify_deletions()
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
