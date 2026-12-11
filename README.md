# Actionbase Agent Store

Actionbase Agent Store gives agent runtimes one member-scoped state API.
Conversation turns are append-only, while workspace documents and memory can
be updated. Redis serves recent turns, and Kafka buffers writes for replay
into SlateDB.

The demo host runs Claw through runtime adapters and binds member state to
Actionbase or a standalone PostgreSQL database. Each enabled feature requires
specific storage operations and guarantees for its deployment topology.
[Runtime adapter contract](contracts/runtime-adapter.md)

This is an experimental personal project developed separately from official
Actionbase releases. Actionbase v3 API parity is in progress.
[Upstream discussion · kakao/actionbase#516](https://github.com/kakao/actionbase/issues/516)

The local demo defaults to one writer per member. Hosted demos can require
member login and coordinate writers across processes. A member lease admits
one attempt before the model runs. Other members can proceed independently.
[Member login](examples/README.md#require-a-login-per-member) ·
[Writer coordination contract](contracts/README.md#coordinated-conversation-writers)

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

The default multi-runtime demo restores recent chat as context. The optional
native modes restore completed nanobot or PicoClaw sessions with a fixed runtime
per member. Both Actionbase and PostgreSQL also support switching between
those two runtimes in one conversation while each keeps its native state.
[Fixed runtime sessions](examples/README.md#use-different-native-runtimes-in-one-demo) ·
[Same-member switching](examples/README.md#switch-native-runtimes-within-one-conversation) ·
[Mixed-runtime browser contract](contracts/mixed_native_browser.py)

Run the demo with PostgreSQL for standalone persistence and writer admission.
The browser contract compares chat, workspace recovery, and member isolation.
The bounded Browser Use example runs two catalog stages and restores the
selection after restart on either backend.
[PostgreSQL setup](examples/README.md#run-with-postgresql) ·
[Browser parity contract](contracts/backend_parity_browser.py) ·
[Browser Use contract](contracts/README.md#browser-use-on-actionbase-and-postgresql)

The fixed OpenClaw 2026.12.7 and Hermes Agent v1.0.0 modes restore a
completed read-only conversation statistics tool result from a private
checkpoint after restart on either backend.
[OpenClaw setup](examples/README.md#resume-completed-openclaw-sessions) ·
[Hermes Agent setup](examples/README.md#resume-completed-hermes-agent-sessions) ·
[OpenClaw contract](contracts/README.md#native-openclaw-checkpoints) ·
[Hermes Agent contract](contracts/README.md#native-hermes-agent-checkpoints)

The pinned ZeroClaw 0.9.0 single-shot mode preserves verbatim chat input
and restores a completed read-only statistics result from its private v2
session on either backend.
[ZeroClaw setup](examples/README.md#resume-completed-zeroclaw-sessions) ·
[ZeroClaw contract](contracts/README.md#native-zeroclaw-checkpoints) ·
[Service comparison](examples/agent-service-capabilities.md) ·
[Runtime adapter matrix](examples/runtime-capabilities.md)

## Example: save a nanobot turn

With the same server running, `uv run examples/nanobot_turn.py` saves one
stub-model exchange through nanobot's `on_session_turn_persisted` hook and
prints the stored turn.

## Tests and direction

Graph contracts cover database, table and alias operations, immutable-edge
writes and range operations, and mutable-edge inserts and point reads. They
run on Redis and SlateDB with MinIO. Conversation tests use Kafka and both
stores and check replay and restart. [HTTP contracts](contracts/README.md)

The longer-term goal is a multi-tenant agent engine for existing services.
The service keeps its user API and owns end-user authentication and
authorization. It calls the proposed Actionbase Agent API using its service
identity and the resolved tenant, member, agent, and session. That API would
orchestrate turns through runtime adapters, stream results, and support resume.
A member could own multiple independent agents, each with durable state that
survives worker replacement. Sessions would scope each agent's conversations.
The current demo exposes member-scoped state and chat routes. An opt-in
service-only API executes turns and reads exact receipts for completed turns.
A pinned ZeroClaw mode also streams live text and a read-only statistics
tool result notification. The calling app owns reconnect replay. The scoped
`/stop` endpoint fences an admitted attempt and preserves committed changes.
Provider termination and product Stop controls remain separate.
[Service API setup](examples/README.md#serve-completed-turns-to-another-service) ·
[Stop semantics](examples/README.md#stop-an-admitted-turn)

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
