#!/usr/bin/env python3
"""Run the first Actionbase v3 immutable-edge HTTP contract."""

import argparse
import json
import sys
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

TABLE = "immutable_log"
INDEX = "seq_asc"
EVENTS = [(1002, "m3", "c"), (1000, "m1", "a"), (1001, "m2", "b")]
SYNC_ACCEPTED = (
    "", "?lock=true&force=false", "?lock=false&force=true",
    "?lock=TRUE&force=FALSE", "?lock=on&force=off", "?lock=yes&force=no",
    "?lock=1&force=0", "?lock=%20false%20&force=++true++",
    "?lock&force", "?unknown=x&LOCK=not_a_bool", "?lock=true&lock=bad",
    "?lock=false&lock=true", "?force=true&force=false",
    "?lock%5B%5D=no&force%5B%5D=yes",
)
SYNC_REJECTED = (
    "?lock=bad", "?force=bad", "?lock=", "?force=", "?lock=%20%20",
    "?lock=bad&lock=true", "?force=bad&force=false", "?lock&lock=true",
    "?lock=&lock=true", "?lock=true,false", "?force%5B%5D=bad",
)



def expect(actual, expected, description):
    if actual != expected:
        raise AssertionError(f"{description}: expected {expected!r}, got {actual!r}")


class Contract:
    def __init__(self, base_url, database, authorization):
        self.base_url = base_url.rstrip("/")
        self.database = database
        self.authorization = authorization
        self.tables = f"/graph/v3/databases/{quote(database, safe='')}/tables"
        self.edges = f"{self.tables}/{TABLE}/edges"

    def request(self, method, path, expected_status=200, body=None, *, empty_response=False):
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        if self.authorization:
            headers["Authorization"] = self.authorization
        request = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urlopen(request, timeout=15) as response:
                status = response.status
                payload = response.read()
        except HTTPError as error:
            with error:
                status = error.code
                payload = error.read()
        expect(status, expected_status, f"{method} {path} ({payload[:600]!r})")
        if empty_response:
            expect(payload, b"", f"{method} {path} body")
        if status == 200 and payload:
            return json.loads(payload)
        return None

    def table_request(self, name=TABLE, direction="OUT", index_names=(INDEX,)):
        return {
            "table": name,
            "schema": {
                "type": "IMMUTABLE_EDGE",
                "source": {"type": "long", "comment": "partition"},
                "target": {"type": "string", "comment": "event ID"},
                "properties": [
                    {"name": "seq", "type": "long", "comment": "sequence", "nullable": False},
                    {"name": "payload", "type": "string", "comment": "payload", "nullable": True},
                ],
                "direction": direction,
                "indexes": [
                    {"index": name, "fields": [{"field": "seq", "order": "ASC"}]}
                    for name in index_names
                ],
                "groups": [],
            },
            "storage": f"datastore://{self.database}/{name}",
            "mode": "SYNC",
            "comment": "Immutable edge HTTP contract",
        }

    def seed(self):
        comment = "Immutable edge HTTP contract"
        database = self.request(
            "POST", "/graph/v3/databases", body={"database": self.database, "comment": comment}
        )
        expect(database["database"], self.database, "database descriptor name")
        expect(database["active"], True, "database descriptor active")
        expect(database["comment"], comment, "database descriptor comment")
        table_request = self.table_request()
        table = self.request("POST", self.tables, body=table_request)
        expect(table["type"], "immutableEdge", "table descriptor type")
        expect(table["schema"]["type"], "immutableEdge", "table schema type")
        expect(table["database"], self.database, "table descriptor database")
        expect(table["table"], TABLE, "table descriptor name")
        expect(table["mode"], "SYNC", "table descriptor mutation mode")
        expect(table["storage"], table_request["storage"], "table descriptor storage")
        expect(table["active"], True, "table descriptor active")
        expect(
            table["schema"]["indexes"],
            [{**table_request["schema"]["indexes"][0], "comment": "", "primary": -1, "batch": 0}],
            "table schema index and defaults",
        )
        mutations = [
            {
                "type": "INSERT",
                "edge": {
                    "version": sequence,
                    "source": 1,
                    "target": target,
                    "properties": {"seq": sequence, "payload": payload},
                },
            }
            for sequence, target, payload in EVENTS
        ]
        response = self.request("POST", self.edges, body={"mutations": mutations})
        expect(
            sorted(
                (result["target"], result["source"], result["status"], result["count"])
                for result in response["results"]
            ),
            sorted((target, 1, "CREATED", 1) for _, target, _ in EVENTS),
            "bulk insert results",
        )

    def sync_mutation(self, number, suffix, status):
        target = f"sync_{number}"
        response = self.request(
            "POST", f"{self.edges}/sync{suffix}", expected_status=status,
            body={
                "mutations": [
                    {
                        "type": "INSERT",
                        "edge": {
                            "version": number, "source": 2, "target": target,
                            "properties": {"seq": number, "payload": target},
                        },
                    }
                ],
                "lock": "ignored body field",
                "force": [],
            },
        )
        if status == 200:
            expect(
                response["results"], [{"source": 2, "target": target, "status": "CREATED", "count": 1}],
                f"SYNC mutation {suffix or '(default)'}",
            )

    def seed_sync(self):
        for number, suffix in enumerate(SYNC_ACCEPTED, 2001):
            self.sync_mutation(number, suffix, 200)
        for number, suffix in enumerate(SYNC_REJECTED, 3001):
            self.sync_mutation(number, suffix, 400)

    def verify_sync(self):
        scan = f"{self.edges}/scan/{INDEX}?start=2&direction=OUT&limit=100"
        response = self.request("GET", scan)
        expect(
            response["edges"],
            [
                {
                    "version": number, "source": 2, "target": f"sync_{number}",
                    "properties": {"seq": number, "payload": f"sync_{number}"}, "context": {},
                }
                for number in range(2001, 2001 + len(SYNC_ACCEPTED))
            ],
            "exact rows from accepted SYNC requests",
        )
        expect(response["hasNext"], False, "SYNC scan has no additional rows")

    def scan(self, limit, offset=None):
        query = {"start": 1, "direction": "OUT", "limit": limit}
        if offset is not None:
            query["offset"] = offset
        return self.request("GET", f"{self.edges}/scan/{INDEX}?{urlencode(query)}")

    def verify(self):
        expected = sorted(EVENTS)
        response = self.scan(len(expected) + 1)
        rows = [
            {
                "version": sequence,
                "source": 1,
                "target": target,
                "properties": {"seq": sequence, "payload": payload},
                "context": {},
            }
            for sequence, target, payload in expected
        ]
        expect(response["edges"], rows, "indexed scan rows and order")
        expect(response["count"], len(expected), "full scan count")
        expect(response["total"], -1, "full scan total sentinel")
        expect(response["context"], {}, "default full scan context")
        expect(response["hasNext"], False, "full scan hasNext")
        expect(response["offset"], None, "full scan offset")
        page = self.scan(2)
        expect([row["target"] for row in page["edges"]], ["m1", "m2"], "first page")
        expect(page["hasNext"], True, "first page hasNext")
        if not isinstance(page["offset"], str) or not page["offset"]:
            raise AssertionError("first page must return a non-empty string offset")
        last_page = self.scan(2, page["offset"])
        expect([row["target"] for row in last_page["edges"]], ["m3"], "last page")
        expect(last_page["hasNext"], False, "last page hasNext")
        expect(last_page["offset"], None, "last page offset")

    def reject_unsupported_operations(self):
        invalid_tables = [
            self.table_request(name="bidirectional", direction="BOTH"),
            self.table_request(name="two_indexes", index_names=(INDEX, "second_index")),
        ]
        for body in invalid_tables:
            self.request("POST", self.tables, expected_status=400, body=body)
        for query in ("", "?source=1", "?target=m1", "?source=1&target=m1",
                      "?source=1&source=2&target=m1&target=m2",
                      "?source=1,2&target=m1,m2", "?source%5B%5D=1&target%5B%5D=m1"):
            self.request("GET", f"{self.edges}/get{query}", expected_status=400)
        self.request(
            "POST", f"{self.edges}/get",
            expected_status=400, body={"source": [1], "target": ["m1"]},
        )
        for kind in ("UPDATE", "DELETE"):
            self.request(
                "POST",
                self.edges,
                expected_status=400,
                body={
                    "mutations": [
                        {
                            "type": kind,
                            "edge": {
                                "version": 2000,
                                "source": 1,
                                "target": "m1",
                                "properties": {"seq": 2000} if kind == "UPDATE" else {},
                            },
                        },
                    ],
                },
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "seed", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--database", help="New fixture database for seed/check, existing for verify")
    parser.add_argument("--authorization", help="Optional Authorization header value")
    args = parser.parse_args()
    if args.command == "verify" and not args.database:
        parser.error("verify requires --database")

    database = args.database or f"contract_{uuid4().hex[:12]}"
    contract = Contract(args.base_url, database, args.authorization)
    try:
        if args.command in ("check", "seed"):
            contract.seed()
            contract.seed_sync()
        if args.command == "check":
            contract.reject_unsupported_operations()
        if args.command in ("check", "verify"):
            contract.verify()
            contract.verify_sync()
    except (AssertionError, KeyError, TypeError, ValueError, OSError) as error:
        print(f"{args.command} failed for {database}: {error}", file=sys.stderr)
        return 1
    print(database)
    return 0


if __name__ == "__main__":
    sys.exit(main())
