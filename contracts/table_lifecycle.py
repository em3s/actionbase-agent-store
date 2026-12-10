#!/usr/bin/env python3
"""Check v3 table activation, metadata deletion, and retained edge data."""

import argparse
import sys
from uuid import uuid4

from immutable_edge import Contract, INDEX, TABLE, expect


class TableLifecycleContract(Contract):
    def __init__(self, base_url, database, authorization):
        super().__init__(base_url, database, authorization)
        self.parent = f"/graph/v3/databases/{database}"
        self.table = f"{self.tables}/{TABLE}"

    def table_status(self, active, comment):
        response = self.request("PUT", self.table, body={"active": active, "comment": comment})
        expect((response["active"], response["comment"]), (active, comment), "table status and comment")
        expect(self.request("GET", self.table), response, "updated table metadata")
        return response

    def check_visibility(self, descriptor, active):
        expect(self.request("GET", self.tables), [descriptor] if active else [], "default table list")
        expect(self.request("GET", self.tables + "?status=INACTIVE"),
               [] if active else [descriptor], "inactive table list")
        expect(self.request("GET", self.tables + "?status=ALL"), [descriptor], "all table list")

    def assert_graph_blocked(self):
        body = {
            "mutations": [
                {
                    "type": "INSERT",
                    "edge": {
                        "version": 2000, "source": 1, "target": "must_not_appear",
                        "properties": {"seq": 2000, "payload": "forbidden mutation"},
                    },
                }
            ],
        }
        self.request("POST", self.edges, expected_status=400, body=body)
        self.request("POST", self.edges + "/sync", expected_status=400, body=body)
        self.request("GET", self.edges + "/get?source=1&target=m1", expected_status=400)
        self.request("POST", self.edges + "/get", expected_status=400,
                     body={"source": [1], "target": ["m1"]})
        self.request("GET", f"{self.edges}/scan/{INDEX}?start=1&direction=OUT&limit=10", expected_status=400)

    def seed(self):
        self.request("PUT", self.table, expected_status=404, body={"comment": "no create"}, empty_response=True)
        self.request("DELETE", self.table, expected_status=204, empty_response=True)
        super().seed()
        created = self.request("GET", self.table)
        self.request("DELETE", self.table, expected_status=400)
        expect(self.request("GET", self.table), created, "active delete never removes the table")

        for change in ({}, {"active": None, "comment": None, "schema": None, "mode": None}):
            expect(self.request("PUT", self.table, body=change), created, "omitted and null values keep descriptor")
        updated = self.request("PUT", self.table, body={"comment": "updated table"})
        expect(updated, {**created, "comment": "updated table"}, "comment-only update")
        echoed = self.request(
            "PUT", self.table,
            body={"schema": self.table_request()["schema"], "comment": "same schema"},
        )
        expect(echoed, {**updated, "comment": "same schema"}, "echoed identical schema is accepted")
        self.request("PUT", self.table, expected_status=400, body={"comment": "x" * 1001})
        expect(self.request("GET", self.table), echoed, "invalid comment update rolls back")
        super().verify()

        disabled = self.table_status(False, "disabled")
        self.check_visibility(disabled, False)
        self.assert_graph_blocked()

        self.request("PUT", self.parent, body={"active": False})
        self.table_status(False, "edited under inactive parent")
        child = self.table_status(True, "reactivated under inactive parent")
        self.check_visibility(child, True)
        self.assert_graph_blocked()
        self.table_status(False, "inactive before parent deletion")

        self.request("DELETE", self.parent, expected_status=204, empty_response=True)
        self.request("GET", self.parent, expected_status=404)
        self.table_status(False, "edited without parent")
        orphan = self.table_status(True, "reactivated without parent")
        self.check_visibility(orphan, True)
        self.assert_graph_blocked()
        self.request("DELETE", self.table, expected_status=400)

        self.table_status(False, "about to delete")
        self.request("DELETE", self.table, expected_status=204, empty_response=True)
        self.request("DELETE", self.table, expected_status=204, empty_response=True)
        self.request("GET", self.table, expected_status=404)
        self.request("PUT", self.table, expected_status=404, body={"active": True}, empty_response=True)
        self.assert_graph_blocked()

        self.request("POST", "/graph/v3/databases", body={"database": self.database, "comment": "recreated parent"})
        self.request("POST", self.tables, body=self.table_request())
        self.table_status(True, "recreated table")

    def verify(self):
        table = self.request("GET", self.table)
        expect(table["comment"], "recreated table", "persisted metadata after recreation")
        expect(table["active"], True, "recreated table is active")
        self.check_visibility(table, True)
        super().verify()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--database", help="Unique fixture database, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    args = parser.parse_args()
    if args.command == "verify" and not args.database:
        parser.error("verify requires --database")
    database = args.database or f"tablelife_{uuid4().hex[:12]}"
    contract = TableLifecycleContract(args.base_url, database, args.authorization)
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
