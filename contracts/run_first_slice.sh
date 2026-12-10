#!/usr/bin/env bash
set -euo pipefail

contract_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
server=${1:-"$contract_dir/../light-server/build/install/actionbase-light/bin/actionbase-light"}
if [[ ! -x "$server" ]]; then
    printf 'Light server launcher is not executable: %s\n' "$server" >&2
    exit 1
fi

export LIGHT_PORT=${LIGHT_PORT:-18880}
export LIGHT_REDIS_URI=${LIGHT_REDIS_URI:-redis://127.0.0.1:16379}
: "${LIGHT_SLATE_URL:?Set LIGHT_SLATE_URL to the SlateDB S3 bucket URL}"

run_id=$(python3 -c 'from uuid import uuid4; print(uuid4().hex[:12])')
export LIGHT_REDIS_KEYSPACE="${LIGHT_REDIS_KEYSPACE:-first_slice}_$run_id"
export LIGHT_SLATE_PATH="${LIGHT_SLATE_PATH:-first_slice}/$run_id"
base_url="http://127.0.0.1:$LIGHT_PORT"
logs=$(mktemp -d "${TMPDIR:-/tmp}/actionbase-first-slice.XXXXXXXX")
server_pid=
active_log=

stop_server() {
    if [[ -z "$server_pid" ]]; then
        return
    fi
    kill -TERM "$server_pid" 2>/dev/null || true
    local deadline=$((SECONDS + 10))
    while kill -0 "$server_pid" 2>/dev/null && (( SECONDS < deadline )); do
        sleep 0.1
    done
    kill -KILL "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=
}

cleanup() {
    local status=$?
    stop_server
    if (( status != 0 )); then
        if [[ -n "$active_log" && -f "$active_log" ]]; then
            tail -n 50 "$active_log" >&2
        fi
        printf 'Server logs: %s\n' "$logs" >&2
    else
        rm -r -- "$logs"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_server() {
    local backend=$1
    local phase=$2
    active_log="$logs/$backend-$phase.log"

    # Refuse to send fixture writes to a server that predates this run.
    python3 - "$LIGHT_PORT" <<'PY'
import socket
import sys

with socket.socket() as address:
    address.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    address.bind(("127.0.0.1", int(sys.argv[1])))
PY

    LIGHT_STORAGE="$backend" "$server" >"$active_log" 2>&1 &
    server_pid=$!

    local deadline=$((SECONDS + 45))
    while (( SECONDS < deadline )); do
        if ! kill -0 "$server_pid" 2>/dev/null; then
            printf 'Light server exited during %s %s\n' "$backend" "$phase" >&2
            return 1
        fi
        if curl --fail --silent --max-time 1 "$base_url/health" >/dev/null; then
            return
        fi
        sleep 0.2
    done
    printf 'Light server readiness timed out during %s %s\n' "$backend" "$phase" >&2
    return 1
}

for backend in redis slatedb; do
    start_server "$backend" initial
    datastore_type=$(printf '%s' "$backend" | tr '[:lower:]' '[:upper:]')
    python3 -B "$contract_dir/service_probe.py" --base-url "$base_url" --datastore-type "$datastore_type"
    database=$(python3 -B "$contract_dir/immutable_edge.py" check --base-url "$base_url")
    metadata_prefix=$(python3 -B "$contract_dir/metadata_read.py" check --with-inactive --base-url "$base_url")
    lifecycle_prefix=$(python3 -B "$contract_dir/metadata_lifecycle.py" check --with-inactive-child --base-url "$base_url")
    table_database=$(python3 -B "$contract_dir/table_lifecycle.py" check --base-url "$base_url")
    alias_prefix=$(python3 -B "$contract_dir/alias_lifecycle.py" check --base-url "$base_url")
    stop_server
    start_server "$backend" restart
    python3 -B "$contract_dir/immutable_edge.py" verify --base-url "$base_url" --database "$database" >/dev/null
    python3 -B "$contract_dir/metadata_read.py" verify --with-inactive --base-url "$base_url" --prefix "$metadata_prefix" >/dev/null
    python3 -B "$contract_dir/metadata_lifecycle.py" verify --with-inactive-child --base-url "$base_url" --prefix "$lifecycle_prefix" >/dev/null
    python3 -B "$contract_dir/table_lifecycle.py" verify --base-url "$base_url" --database "$table_database" >/dev/null
    python3 -B "$contract_dir/alias_lifecycle.py" verify --base-url "$base_url" --prefix "$alias_prefix" >/dev/null
    stop_server
    printf '%s: immutable-edge and metadata contracts passed after restart (%s, %s, %s, %s, %s)\n' \
        "$backend" "$database" "$metadata_prefix" "$lifecycle_prefix" "$table_database" "$alias_prefix"
done
