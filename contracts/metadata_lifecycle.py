#!/usr/bin/env python3
"""Check v3 database updates, deactivation guards, deletion, and persisted status."""

import argparse
import json
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from immutable_edge import Contract, expect

DATABASES = "/graph/v3/databases"
CHILD = "active_child"
UPDATED = "updated comment"
BLOCKED = "original comment"


class DatabaseLifecycleContract(Contract):
    def __init__(self, base_url, prefix, authorization, with_inactive_child):
        self.prefix = prefix
        self.with_inactive_child = with_inactive_child
        super().__init__(base_url, self.name("blocked"), authorization)

    def name(self, suffix):
        return f"{self.prefix}_{suffix}"

    def path(self, suffix):
        return f"{DATABASES}/{self.name(suffix)}"

    def expect_empty(self, method, path, status, body=None):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if body is not None else {}
        if self.authorization:
            headers["Authorization"] = self.authorization
        request = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            expect(response.status, status, f"{method} {path} status")
            expect(response.read(), b"", f"{method} {path} body")

    def descriptor(self, body, suffix, active, comment):
        expect(body["database"], self.name(suffix), f"{suffix} descriptor name")
        expect(body["active"], active, f"{suffix} descriptor active")
        expect(body["comment"], comment, f"{suffix} descriptor comment")

    def verify_statuses(self, active, inactive):
        for query, expected in (
            ("", active),
            ("?status=ACTIVE", active),
            ("?status=INACTIVE", inactive),
            ("?status=ALL", {**active, **inactive}),
        ):
            rows = self.request("GET", DATABASES + query)
            actual = [
                (row["database"], row["active"], row["comment"])
                for row in rows
                if row["database"].startswith(f"{self.prefix}_")
            ]
            expect(actual, sorted((self.name(name), *fields) for name, fields in expected.items()),
                   f"database filters {query or '(default)'}")

    def seed(self):
        absent = self.path("deleted")
        self.expect_empty("PUT", absent, 404, body={"comment": "does not create a database"})
        self.expect_empty("DELETE", absent, 204)

        for suffix in ("kept", "deleted", "blocked"):
            created = self.request(
                "POST", DATABASES, body={"database": self.name(suffix), "comment": BLOCKED},
            )
            self.descriptor(created, suffix, True, BLOCKED)

        kept = self.path("kept")
        self.request("DELETE", kept, expected_status=400)
        changed = self.request("PUT", kept, body={"comment": UPDATED})
        self.descriptor(changed, "kept", True, UPDATED)
        for body in ({}, {"active": None, "comment": None}):
            expect(self.request("PUT", kept, body=body), changed, "null or omitted values preserve descriptor")

        self.descriptor(self.request("PUT", kept, body={"active": False}), "kept", False, UPDATED)
        self.verify_statuses(
            active={"deleted": (True, BLOCKED), "blocked": (True, BLOCKED)},
            inactive={"kept": (False, UPDATED)},
        )
        self.descriptor(
            self.request("PUT", kept, body={"active": True, "comment": "reactivated"}),
            "kept", True, "reactivated",
        )
        self.descriptor(
            self.request("PUT", kept, body={"active": False, "comment": UPDATED}),
            "kept", False, UPDATED,
        )
        kept_table = {
            **self.table_request(name="forbidden_child"),
            "storage": f"datastore://{self.name('kept')}/forbidden_child",
        }
        self.request("POST", f"{kept}/tables", expected_status=400, body=kept_table)

        self.request("POST", self.tables, body=self.table_request(name=CHILD))
        blocked = self.path("blocked")
        self.request("PUT", blocked, expected_status=400, body={"active": False, "comment": "must roll back"})
        self.descriptor(self.request("GET", blocked), "blocked", True, BLOCKED)
        self.request("DELETE", blocked, expected_status=400)

        self.descriptor(self.request("PUT", absent, body={"active": False}), "deleted", False, BLOCKED)
        self.expect_empty("DELETE", absent, 204)
        self.expect_empty("DELETE", absent, 204)

        if self.with_inactive_child:
            child = self.request("PUT", f"{self.tables}/{CHILD}", body={"active": False})
            expect(child["active"], False, "inactive child fixture")
            self.descriptor(self.request("PUT", blocked, body={"active": False}), "blocked", False, BLOCKED)
            self.expect_empty("DELETE", blocked, 204)

    def verify(self):
        self.descriptor(self.request("GET", self.path("kept")), "kept", False, UPDATED)
        self.request("GET", self.path("deleted"), expected_status=404)
        self.expect_empty("PUT", self.path("deleted"), 404, body={"active": True})
        child = self.request("GET", f"{self.tables}/{CHILD}")
        expect(child["table"], CHILD, "child descriptor after parent operations")
        expect(child["active"], not self.with_inactive_child, "child state after parent operations")
        if self.with_inactive_child:
            self.request("GET", self.path("blocked"), expected_status=404)
            expect(self.request("GET", self.tables + "?status=ALL"), [child],
                   "deleting inactive parent preserves inactive child descriptors")
            active = {}
        else:
            self.descriptor(self.request("GET", self.path("blocked")), "blocked", True, BLOCKED)
            expect(self.request("GET", self.tables), [child], "active child remains after rejected operations")
            active = {"blocked": (True, BLOCKED)}
        self.verify_statuses(active=active, inactive={"kept": (False, UPDATED)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--prefix", help="Unique fixture name, required for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    parser.add_argument(
        "--with-inactive-child", action="store_true",
        help="Use table PUT to show inactive children survive parent deletion",
    )
    args = parser.parse_args()
    if args.command == "verify" and not args.prefix:
        parser.error("verify requires --prefix")
    prefix = args.prefix or f"lifecycle_{uuid4().hex[:12]}"
    contract = DatabaseLifecycleContract(args.base_url, prefix, args.authorization, args.with_inactive_child)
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
