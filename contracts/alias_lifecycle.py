#!/usr/bin/env python3
"""Check v3 alias metadata, table guards, and graph target resolution."""

import argparse
import sys
from uuid import uuid4

from immutable_edge import Contract, INDEX, expect

DATABASES = "/graph/v3/databases"
DESCRIPTOR_FIELDS = {
    "tenant", "database", "alias", "table", "active", "comment",
    "revision", "createdAt", "createdBy", "updatedAt", "updatedBy",
}


class AliasLifecycleContract(Contract):
    def __init__(self, base_url, prefix, authorization, reference):
        super().__init__(base_url, f"{prefix}_main", authorization)
        self.other = f"{prefix}_other"
        self.orphan = f"{prefix}_orphan"
        self.reference = reference

    def aliases(self, database):
        return f"{DATABASES}/{database}/aliases"

    def tables_in(self, database):
        return f"{DATABASES}/{database}/tables"

    def create_alias(self, database, alias, table, status=200):
        return self.request(
            "POST", self.aliases(database), expected_status=status,
            body={"alias": alias, "table": table, "comment": f"alias {alias}", "active": False},
        )

    def change_alias(self, alias, body, database=None):
        path = f"{self.aliases(database or self.database)}/{alias}"
        response = self.request("PUT", path, body=body)
        expect(self.request("GET", path), response, f"persisted alias update {alias}")
        return response

    def descriptor(self, response, database, alias, table, active, comment):
        expect(set(response), DESCRIPTOR_FIELDS, "alias descriptor fields")
        actual = tuple(response[key] for key in ("database", "alias", "table", "active", "comment"))
        expect(actual, (database, alias, table, active, comment), "alias descriptor metadata")

    def create_table(self, database, table, status=200):
        fixture = Contract(self.base_url, database, self.authorization)
        return self.request(
            "POST", self.tables_in(database), expected_status=status,
            body=fixture.table_request(name=table),
        )

    def mutate(self, database, name, target, turn, status=200):
        result = self.request(
            "POST", f"{self.tables_in(database)}/{name}/edges", expected_status=status,
            body={
                "mutations": [
                    {
                        "type": "INSERT",
                        "edge": {
                            "version": turn, "source": 1, "target": target,
                            "properties": {"seq": turn, "payload": target},
                        },
                    }
                ]
            },
        )
        if status == 200:
            expect(result["results"], [{"source": 1, "target": target, "status": "CREATED", "count": 1}],
                   f"edge mutation through {database}.{name}")

    def scan(self, database, name, expected=None, status=200):
        body = self.request(
            "GET", f"{self.tables_in(database)}/{name}/edges/scan/{INDEX}?start=1&direction=OUT&limit=10",
            expected_status=status,
        )
        if status == 200:
            expect([row["target"] for row in body["edges"]], expected, f"graph resolution {database}.{name}")

    def unresolved(self, database, alias):
        # Upstream may retain a previous runtime binding or return an empty
        # synthetic label. Agent Store resolves only the current persisted target.
        if not self.reference:
            self.scan(database, alias, status=400)
            self.mutate(database, alias, "must_not_be_written", 2000, status=400)

    def seed(self):
        aliases = self.aliases(self.database)
        head = aliases + "/head"
        self.request("PUT", head, expected_status=404, body={"comment": "missing"}, empty_response=True)
        self.request("DELETE", head, expected_status=204, empty_response=True)
        expect(self.request("GET", aliases), [], "missing database alias collection")

        for database in (self.database, self.other, self.orphan):
            self.request("POST", DATABASES, body={"database": database, "comment": "alias fixture"})
        for name in ("left", "right", "cold"):
            self.create_table(self.database, name)
        self.request("PUT", self.tables_in(self.database) + "/cold", body={"active": False})
        self.create_table(self.other, "only_other")
        self.mutate(self.database, "left", "left_row", 1000)
        self.mutate(self.database, "right", "right_row", 1000)
        self.mutate(self.other, "only_other", "other_namespace_row", 1000)

        for alias, target in (
            ("right", "left"), ("cold", "left"), ("absent_target", "does_not_exist"),
            ("wrong_namespace", "only_other"), ("qualified", f"{self.other}.only_other"),
        ):
            self.create_alias(self.database, alias, target, status=400)

        created = self.create_alias(self.database, "head", "left")
        self.descriptor(created, self.database, "head", "left", True, "alias head")
        self.descriptor(self.create_alias(self.other, "head", "only_other"), self.other,
                        "head", "only_other", True, "alias head")
        self.create_alias(self.database, "chain", "head", status=400)
        self.request(
            "POST", aliases, empty_response=True,
            body={"alias": "head", "table": "right", "comment": "must not replace existing alias"},
        )
        expect(self.request("GET", head), created, "duplicate alias POST leaves existing metadata unchanged")
        self.create_table(self.database, "head", status=400)
        self.request("GET", self.tables_in(self.database) + "/head", expected_status=404)
        self.request("DELETE", head, expected_status=400)

        for no_change in ({}, {"active": None, "table": None, "comment": None}):
            expect(self.change_alias("head", no_change), created, "empty and null alias update")
        self.scan(self.database, "head", ["left_row"])
        self.mutate(self.database, "head", "row_via_alias", 1001)
        self.scan(self.database, "left", ["left_row", "row_via_alias"])
        self.scan(self.other, "head", ["other_namespace_row"])
        self.request("PUT", self.tables_in(self.database) + "/left", expected_status=400,
                     body={"active": False, "comment": "must not apply"})
        expect(self.request("GET", self.tables_in(self.database) + "/left")["comment"],
               "Immutable edge HTTP contract", "active alias blocks table deactivation atomically")

        switched = self.change_alias("head", {"table": "right", "comment": "retargeted"})
        self.descriptor(switched, self.database, "head", "right", True, "retargeted")
        self.scan(self.database, "head", ["right_row"])
        self.change_alias("head", {"table": "cold"})
        self.unresolved(self.database, "head")
        self.change_alias("head", {"table": "does_not_exist"})
        self.unresolved(self.database, "head")
        self.change_alias("head", {"table": "head"})
        self.unresolved(self.database, "head")
        self.change_alias("head", {"table": "right"})
        self.scan(self.database, "head", ["right_row"])

        dangling = self.create_alias(self.database, "dangling", "cold")
        self.descriptor(dangling, self.database, "dangling", "cold", True, "alias dangling")
        self.unresolved(self.database, "dangling")
        self.request("PUT", self.tables_in(self.database) + "/cold", body={"active": True})
        if not self.reference:
            self.scan(self.database, "dangling", [])
        self.request("PUT", self.tables_in(self.database) + "/cold", expected_status=400,
                     body={"active": False})
        self.change_alias("dangling", {"table": "does_not_exist"})
        self.unresolved(self.database, "dangling")

        self.create_alias(self.database, "muted", "left")
        self.change_alias("muted", {"active": False})
        self.create_table(self.database, "muted", status=400)
        self.scan(self.database, "muted", status=400)
        self.mutate(self.database, "muted", "inactive_alias", 2000, status=400)
        self.request("PUT", self.tables_in(self.database) + "/left", body={"active": False})

        retired = aliases + "/retired"
        self.create_alias(self.database, "retired", "right")
        self.change_alias("retired", {"active": False})
        self.request("DELETE", retired, expected_status=204, empty_response=True)
        self.request("DELETE", retired, expected_status=204, empty_response=True)
        self.request("GET", retired, expected_status=404)
        self.create_table(self.database, "retired")

        orphan_parent = f"{DATABASES}/{self.orphan}"
        self.create_table(self.orphan, "cold")
        self.request("PUT", self.tables_in(self.orphan) + "/cold", body={"active": False})
        self.create_alias(self.orphan, "orphan", "cold")
        self.request("PUT", orphan_parent, body={"active": False})
        self.create_alias(self.orphan, "forbidden", "cold", status=400)
        self.change_alias("orphan", {"comment": "parent inactive"}, database=self.orphan)
        self.request("DELETE", orphan_parent, expected_status=204, empty_response=True)
        self.change_alias("orphan", {"active": False}, database=self.orphan)
        self.change_alias("orphan", {"active": True, "comment": "no parent"}, database=self.orphan)

    def verify(self):
        aliases = self.aliases(self.database)
        for status, names in (
            ("", ["dangling", "head"]), ("ACTIVE", ["dangling", "head"]),
            ("INACTIVE", ["muted"]), ("ALL", ["dangling", "head", "muted"]),
        ):
            records = self.request("GET", f"{aliases}?status={status}")
            expect([record["alias"] for record in records], names, f"ordered alias list {status!r}")
        self.request("GET", aliases + "?status=all", expected_status=400)
        self.descriptor(self.request("GET", aliases + "/head"), self.database,
                        "head", "right", True, "retargeted")
        self.descriptor(self.request("GET", aliases + "/dangling"), self.database,
                        "dangling", "does_not_exist", True, "alias dangling")
        self.descriptor(self.request("GET", aliases + "/muted"), self.database,
                        "muted", "left", False, "alias muted")
        alias_edges = self.tables_in(self.database) + "/head/edges"
        self.request("GET", self.tables_in(self.database) + "/head", expected_status=404)
        self.request("GET", alias_edges + "/get?source=1&target=right_row", expected_status=400)
        self.request("POST", alias_edges + "/get", expected_status=400,
                     body={"source": [1], "target": ["right_row"]})
        self.scan(self.database, "head", ["right_row"])
        self.scan(self.other, "head", ["other_namespace_row"])
        self.scan(self.database, "muted", status=400)
        self.unresolved(self.database, "dangling")
        orphan = self.request("GET", self.aliases(self.orphan) + "/orphan")
        self.descriptor(orphan, self.orphan, "orphan", "cold", True, "no parent")
        self.unresolved(self.orphan, "orphan")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--prefix", help="Unique fixture name, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    parser.add_argument("--reference", action="store_true", help="Skip graph assertions for legacy unresolved aliases")
    args = parser.parse_args()
    if args.command == "verify" and not args.prefix:
        parser.error("verify requires --prefix")
    prefix = args.prefix or f"aliaslife_{uuid4().hex[:12]}"
    contract = AliasLifecycleContract(args.base_url, prefix, args.authorization, args.reference)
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
