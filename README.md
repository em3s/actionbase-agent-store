# Actionbase Agent Store

Actionbase Agent Store is a shared store for Claw and custom conversation
runtimes. A runtime can restart with an empty workspace and load a member's
saved profile and recent turns through one Actionbase API. The goal is one
database for stateless, multi-tenant services, including memory and application
state.

This is an experimental personal project developed separately from official
Actionbase releases. Actionbase v3 API parity is in progress.
[Upstream discussion · kakao/actionbase#516](https://github.com/kakao/actionbase/issues/516)

The local demo scopes data by member ID and assumes one writer per member.
Hosted use requires tenant authentication and write coordination.
The [runtime capability matrix](examples/runtime-capabilities.md) records
which recovery and memory behaviors are verified.

Actionbase stores workspace profiles in `agent_store.workspace`, durable
turns in `agent_store.conversation_turns`, and ZeroClaw's keyed memories
in `agent_store.memory_entries`. Inspect them in the demo's
[Database tab](examples/README.md#browse-managed-tables).

## How it works

```mermaid
flowchart TB
    Runtime["Agent runtimes<br/>OpenClaw · nanobot · ZeroClaw<br/>NanoClaw · PicoClaw · Hermes Agent<br/>or your own"]
    Chat["Chat UI"]
    subgraph Loop["Agent conversation loop"]
        Context["Load context"]
        Run["Run the model and tools"]
        Save["Save turn"]
        Context --> Run --> Save
        Save -->|Next turn| Context
    end
    Chat -->|Send message| Runtime
    Runtime --> Context
    Context -->|Read profile and recent turns| Store["Actionbase Agent Store<br/>One API · Member-scoped state"]
    Save -.->|Append turn| Store
    Chat -->|Read history| Store
    Store -.->|Publish turn| Kafka[("Kafka<br/>Buffers write bursts")]
    Store -->|Read recent turns| Redis[("Hot tier · Redis<br/>Recent-turn cache")]
    Store -.->|Cache after ack| Redis
    Store -->|Read history| Slate[("Durable tier · SlateDB<br/>History on object storage")]
    Store -.->|Persist turn| Slate
    Kafka -.->|Consume turns| Worker["Async streaming worker"]
    Worker -.->|Apply turn| Store
    subgraph Downstream["Downstream sinks"]
        Olap[("OLAP<br/>e.g. ClickHouse")]
        Search[("Full-text search<br/>e.g. OpenSearch")]
        Iceberg[("Iceberg tables<br/>Event archive")]
    end
    Kafka -.-> Olap
    Kafka -.-> Search
    Kafka -.-> Iceberg
```

**Arrow legend** · `──▶` Read or loop step · `┄┄▶` Write or asynchronous event

Conversation was the first workload. Kafka confirms each append before Agent
Store updates Redis. A cache update failure can still return HTTP 503 after
Kafka accepts the turn. The worker applies turns in batches and commits its
offset after SlateDB persists them.

Redis caches recent turns. SlateDB keeps the full history on object storage.
The API gives the runtime and chat UI the same bounded, ordered, deduplicated
window. It reads both stores in parallel. If SlateDB exceeds 50 ms, the API
returns the Redis result only when it covers the entire window. An incomplete
window returns HTTP 503.

The write path follows the [Actionbase async processing pattern](https://kakao.github.io/actionbase/stories/use-cases/kakaotalk-gift-recent-views/).
The worker can run [in a separate process](contracts/README.md#external-kafka-worker).

## Try the chat demo

Start the [test services](.agents/README.md) with Redis, a SlateDB test bucket,
and a Kafka topic named `nanobot-demo`. [Build](#build) the server and run it
with the test bucket's S3 configuration.

```sh
export ACTIONBASE_AGENT_STORE_STORAGE=slatedb
export ACTIONBASE_AGENT_STORE_SLATE_URL=s3://actionbase-agent-store-test
export ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI=redis://127.0.0.1:16379
export ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
export ACTIONBASE_AGENT_STORE_KAFKA_TOPIC=nanobot-demo
export ACTIONBASE_AGENT_STORE_KAFKA_GROUP_ID=nanobot-demo
export ACTIONBASE_AGENT_STORE_CONVERSATION_WRITE_ENABLED=true
agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store
```

In another terminal, start the demo with [uv](https://docs.astral.sh/uv/).

```sh
uv run examples/nanobot_web.py
```

Open `http://127.0.0.1:8090`, save a note in `MEMORY.md` under **Workspace**,
and send a message. Restart the demo with the same `--member-id` and add a
second runtime with `--runtime NAME=EXECUTABLE`. Select that runtime in the
chat and ask about the previous turn. The [demo guide](examples/README.md)
covers runtime setup, live models, and turn traces.

The default multi-runtime demo restores chat history for display and uses recent
messages as context. An experimental [completed nanobot session mode](contracts/README.md#completed-nanobot-sessions)
resumes native tool context from Actionbase after a cold restart. It requires a
fresh member, a nanobot-only demo, and a private token on both hosts.

## Example: save a nanobot turn

With the same server running, `uv run examples/nanobot_turn.py` saves one
stub-model exchange through nanobot's `on_session_turn_persisted` hook and
prints the stored turn.

## Tests and direction

Graph contracts cover database, table and alias operations, immutable-edge
writes and range operations, and mutable-edge inserts and point reads. They
run on Redis and SlateDB with MinIO. Conversation tests use Kafka and both
stores and check replay and restart. [HTTP contracts](contracts/README.md)

Agent Store targets overall request throughput comparable to Actionbase's
reported production peak of about two million requests per minute. The
Actionbase figure covers a mix of reads and writes on HBase. Agent Store
still needs a benchmark at that scale and horizontal write scaling that
preserves turn order. [Actionbase benchmarks](https://kakao.github.io/actionbase/operations/benchmarks/#production-traffic)

AI coding agents implement and test one contract at a time against the pinned
Actionbase reference and each supported backend. We plan to contribute broadly
useful changes upstream. [Development workflow](AGENTS.md) · [Actionbase](https://github.com/kakao/actionbase)

## Build

Use JDK 25 and the included Gradle wrapper.

```sh
./gradlew -p agent-store-server installDist
```

Run the [local checks and integration tests](.agents/README.md).
