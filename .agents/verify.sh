#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'TEXT'
Usage: .agents/verify.sh [--local | --storage | --all]

  --local    Build the distribution and run the local deadline contract.
  --storage  Also run Redis and SlateDB HTTP and restart contracts (default).
  --all      Also run Kafka relay, external worker, and conversation contracts.

See .agents/README.md for test services and environment settings.
TEXT
}

mode=${1:---storage}
if (( $# > 1 )); then
    usage >&2
    exit 2
fi
case "$mode" in
    --help|-h) usage; exit 0 ;;
    --local|--storage|--all) ;;
    *) usage >&2; exit 2 ;;
esac

: "${JAVA_HOME:?Set JAVA_HOME to a JDK 25 installation}"
if [[ ! -x "$JAVA_HOME/bin/java" ]]; then
    printf 'JAVA_HOME does not contain an executable bin/java.\n' >&2
    exit 2
fi

if [[ "$mode" != --local ]]; then
    : "${ACTIONBASE_AGENT_STORE_REDIS_URI:?Set ACTIONBASE_AGENT_STORE_REDIS_URI to a disposable Redis service}"
    : "${ACTIONBASE_AGENT_STORE_SLATE_URL:?Set ACTIONBASE_AGENT_STORE_SLATE_URL to a disposable test bucket}"
fi
if [[ "$mode" == --all ]]; then
    : "${KAFKA_HOME:?Set KAFKA_HOME to a Kafka distribution}"
    if [[ ! -x "$KAFKA_HOME/bin/kafka-topics.sh" ]]; then
        printf 'KAFKA_HOME does not contain bin/kafka-topics.sh.\n' >&2
        exit 2
    fi
    kafka_bin=$(cd -- "$KAFKA_HOME/bin" && pwd)
    kafka_bootstrap=${ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:19092}
    conversation_redis=${ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI:-$ACTIONBASE_AGENT_STORE_REDIS_URI}
fi

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"
./gradlew -p agent-store-server installDist

distribution="$repo/agent-store-server/build/install/actionbase-agent-store"
server="$distribution/bin/actionbase-agent-store"
"$JAVA_HOME/bin/java" --class-path "$distribution/lib/*" contracts/ConversationReadDeadline.java

if [[ "$mode" == --local ]]; then
    exit 0
fi

# Each contract sets only the runtime configuration it needs.
unset ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED
unset ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS ACTIONBASE_AGENT_STORE_KAFKA_TOPIC ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID
unset ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE ACTIONBASE_AGENT_STORE_APPLY_URL ACTIONBASE_AGENT_STORE_APPLY_TOKEN
unset ACTIONBASE_AGENT_STORE_KAFKA_BATCH_SIZE
ACTIONBASE_AGENT_STORE_HOST=127.0.0.1 bash contracts/run_first_slice.sh "$server"

if [[ "$mode" == --all ]]; then
    python3 -B contracts/kafka_relay.py --server "$server" \
        --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/conversation_read.py --server "$server"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/conversation_write.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/conversation_event_scope.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/conversation_history.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    python3 -B contracts/conversation_history.py --server "$server" --storage redis
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/external_worker.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/external_worker_batch.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI="$conversation_redis" \
        python3 -B contracts/session_checkpoint.py --server "$server" \
            --kafka-bin "$kafka_bin" --bootstrap "$kafka_bootstrap"
    python3 -B contracts/nanobot_chain.py --server "$server" --storage redis
    python3 -B contracts/nanobot_chain.py --server "$server" --storage slatedb
fi
