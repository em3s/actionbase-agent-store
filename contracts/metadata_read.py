#!/usr/bin/env python3
"""Check the Actionbase v3 database and table read contracts over HTTP."""

import argparse
import sys
from uuid import uuid4

from immutable_edge import Contract, expect

DATABASES = "/graph/v3/databases"
ACTIVE_NAMES = ("alpha", "zeta")
STATUSES = (None, "", "ACTIVE", "INACTIVE", "ALL")


class MetadataReadContract(Contract):
    def __init__(self, base_url, prefix, authorization, with_inactive):
        super().__init__(base_url, f"{prefix}_alpha", authorization)
        self.prefix = prefix
        self.with_inactive = with_inactive
        self.missing_database = f"{DATABASES}/{prefix}_missing"

    def seed(self):
        for suffix in ("zeta", "inactive", "alpha"):
            if suffix == "inactive" and not self.with_inactive:
                continue
            database = self.request(
                "POST", DATABASES,
                body={"database": f"{self.prefix}_{suffix}", "comment": suffix, "active": False},
            )
            expect(database["active"], True, "database creation ignores active:false")
        for name in ("zeta", "inactive", "alpha"):
            if name == "inactive" and not self.with_inactive:
                continue
            table = self.request(
                "POST", self.tables,
                body={**self.table_request(name=name), "comment": name, "active": False},
            )
            expect(table["active"], True, "table creation ignores active:false")
        if self.with_inactive:
            for path in (f"{DATABASES}/{self.prefix}_inactive", f"{self.tables}/inactive"):
                descriptor = self.request("PUT", path, body={"active": False})
                expect(descriptor["active"], False, f"deactivate fixture at {path}")

    def verify(self):
        databases = self.read_records(DATABASES, "database", True)
        tables = self.read_records(self.tables, "table", False)
        for status in STATUSES:
            suffix = "" if status is None else f"?status={status}"
            expect(
                self.request("GET", f"{self.missing_database}/tables{suffix}"),
                [],
                f"list tables for missing database with status {status!r}",
            )
        expect(self.request("GET", f"{DATABASES}/{self.prefix}_zeta/tables"), [], "empty table list")
        for path in (DATABASES, self.tables, f"{self.missing_database}/tables"):
            for status in ("all", "unknown"):
                self.request("GET", f"{path}?status={status}", expected_status=400)
        for path in (
            self.missing_database, f"{self.tables}/missing", f"{self.missing_database}/tables/missing"
        ):
            self.request("GET", path, expected_status=404)
        for name, descriptor in databases.items():
            expect(self.request("GET", f"{DATABASES}/{name}"), descriptor, f"get database {name}")
        for name, descriptor in tables.items():
            expect(self.request("GET", f"{self.tables}/{name}"), descriptor, f"get table {name}")

    def read_records(self, path, field, is_database):
        def name(suffix):
            return f"{self.prefix}_{suffix}" if is_database else suffix

        active = {name(suffix): True for suffix in ACTIVE_NAMES}
        inactive = {name("inactive"): False} if self.with_inactive else {}
        expected_by_status = {
            None: active,
            "": active,
            "ACTIVE": active,
            "INACTIVE": inactive,
            "ALL": {**active, **inactive},
        }
        all_records = {}
        for status, expected in expected_by_status.items():
            suffix = "" if status is None else f"?status={status}"
            records = self.request("GET", path + suffix)
            if is_database:
                records = [
                    record for record in records if record[field].startswith(f"{self.prefix}_")
                ]
            expect(
                [(record[field], record["active"]) for record in records],
                sorted(expected.items()),
                f"{path} ordering and active flags for status {status!r}",
            )
            if status == "ALL":
                all_records = {record[field]: record for record in records}
        for record_name, descriptor in all_records.items():
            expected_comment = record_name[len(self.prefix) + 1:] if is_database else record_name
            expect(descriptor["comment"], expected_comment, f"{record_name} descriptor comment")
            if not is_database:
                expect(descriptor["database"], self.database, f"{record_name} database")
                expect(descriptor["type"], "immutableEdge", f"{record_name} descriptor type")
        return all_records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--prefix", help="Unique fixture name, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    parser.add_argument(
        "--with-inactive", action="store_true",
        help="Use PUT to deactivate fixture records and verify nonempty inactive results",
    )
    args = parser.parse_args()
    if args.command == "verify" and not args.prefix:
        parser.error("verify requires --prefix")
    prefix = args.prefix or f"metadata_{uuid4().hex[:12]}"
    contract = MetadataReadContract(args.base_url, prefix, args.authorization, args.with_inactive)
    try:
        if args.command in ("check", "seed"):
            contract.seed()
        if args.command in ("check", "verify"):
            contract.verify()
    except (AssertionError, KeyError, TypeError, ValueError, OSError) as error:
        print(f"{args.command} failed for {prefix}: {error}", file=sys.stderr)
        return 1
    print(prefix)
    return 0


if __name__ == "__main__":
    sys.exit(main())
