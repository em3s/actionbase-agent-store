#!/usr/bin/env python3
"""Check the public v3 service and datastore probes."""

import argparse
import os
import sys

from immutable_edge import Contract, expect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument(
        "--datastore-type",
        choices=("MEMORY", "REDIS", "SLATEDB"),
        default=os.getenv("ACTIONBASE_AGENT_STORE_DATASTORE_TYPE", "MEMORY"),
        help="Expected datastore type, defaulting to ACTIONBASE_AGENT_STORE_DATASTORE_TYPE or MEMORY",
    )
    parser.add_argument("--authorization", help="Optional Authorization header value")
    args = parser.parse_args()
    contract = Contract(args.base_url, "", args.authorization)
    try:
        expect(contract.request("GET", "/graph/v3"), {"engine": "v3"}, "v3 engine probe")
        expect(
            contract.request("GET", "/graph/v3/datastore"),
            {"type": args.datastore_type, "configuration": {}},
            "datastore probe with no backend configuration exposed",
        )
    except (AssertionError, ValueError, OSError) as error:
        print(f"Service probe contract failed: {error}", file=sys.stderr)
        return 1
    print(f"v3 service and datastore probes passed ({args.datastore_type})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
