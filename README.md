# Actionbase Agent Store

> **Status: experimental personal project**, developed separately from official Actionbase releases. The conversation path and immutable-edge tables are covered by contracts today. Full Actionbase v3 API parity is in progress.

[Upstream discussion · kakao/actionbase#516](https://github.com/kakao/actionbase/issues/516)

Agent services usually pair a cache with a durable database. Each team then rebuilds the same plumbing on top: event delivery, replay after failures, cache updates, and merging recent turns with long-term history.

Actionbase Agent Store packages that plumbing behind one tested API, built on Actionbase v3. Conversation is the first workload. An agent appends a turn with one call. Kafka carries the event, Redis serves recent turns, and SlateDB keeps durable history. The agent loop and the chat UI read the same ordered, deduplicated turns.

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
    Context -->|Read recent turns| Store["Actionbase Agent Store<br/>One API · Ordered, deduplicated turns"]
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

- **Async write.** An append is accepted once Kafka acknowledges it. The store then updates Redis. Kafka buffers write bursts, and the async worker can send turns back to Agent Store in batches. The worker commits its offset after SlateDB makes the batch durable. If Kafka does not acknowledge the append, the call returns HTTP 503 and Redis is left untouched.
- **Hot tier.** Redis keeps a bounded window of recent turns, so the agent loop reads its next context from memory when Redis has the requested window.
- **Durable tier.** SlateDB on object storage keeps full history for the chat UI and for recovery after a cache miss. Long-term growth stays off the in-memory tier.
- **One read contract.** Reads query both tiers in parallel and merge them into one window. If SlateDB misses its 50 ms budget, Redis answers alone when it covers every requested turn. Otherwise the read returns HTTP 503.

The write path follows the [Actionbase async processing pattern](https://kakao.github.io/actionbase/stories/use-cases/kakaotalk-gift-recent-views/). The streaming worker can run in the server process or [as a separate process](contracts/README.md#external-kafka-worker).

Separate Kafka consumers can feed OLAP, full-text search indexes, and
[Iceberg tables](https://iceberg.apache.org/docs/nightly/kafka-connect/).

## Example: save a nanobot turn

The [runnable example](examples/nanobot_turn.py) uses nanobot's `on_session_turn_persisted` hook to send one completed user and assistant exchange to Agent Store, then reads it back through the same API a chat UI would use. It uses a stub model and a temporary nanobot SQLite session.

Start the [test services](.agents/README.md) with a disposable Redis instance, a SlateDB test bucket, and an existing Kafka topic named `nanobot-demo`. Then [build](#build) and run the server with conversation writes enabled, using the same S3 configuration as the harness.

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

In another terminal, run the example with [uv](https://docs.astral.sh/uv/).

```sh
uv run examples/nanobot_turn.py --base-url http://127.0.0.1:8080
```

The example expects HTTP 202 on append and prints the turn it reads back. The same turn stays readable from SlateDB after a server restart with an empty Redis cache.

### Try it in a browser

With the same server running, start the [nanobot web demo](examples/nanobot_web.py).

```sh
uv run examples/nanobot_web.py --base-url http://127.0.0.1:8080 --port 8090
```

Open `http://127.0.0.1:8090`, send a message, and then ask what you said. The
demo model recalls the previous message from the context loaded from Agent
Store. **Reload history** reads the same turn window a chat UI would use.

## What is covered

- Database and immutable-edge table lifecycle
- Alias metadata and resolution
- Indexed immutable-edge writes, scans, and range operations
- Conversation writes and reads across Kafka, Redis, and SlateDB
- A runnable nanobot integration example and local chat demo

Graph contracts run against both Redis and SlateDB on MinIO. The conversation contracts exercise Kafka, Redis, and SlateDB together. Persistence checks restart the server.

## Direction

[Actionbase reports a production peak of about two million requests per minute](https://kakao.github.io/actionbase/operations/benchmarks/#production-traffic).
Agent Store targets comparable request throughput for conversation workloads.
The plan is to shard by conversation ID, keeping each conversation on one
Kafka partition and one SlateDB shard, with one writer per shard.

Conversations are the first workload. The longer-term goal is one primary database API for an entire agent service, with no separate MySQL or PostgreSQL application database. That includes indexing, querying, durable updates, and recovery for conversations and the service's other data.

After nanobot, runtimes we intend to integrate with include [OpenClaw](https://github.com/openclaw/openclaw), [ZeroClaw](https://github.com/zeroclaw-labs/zeroclaw), [NanoClaw](https://github.com/nanocoai/nanoclaw), [PicoClaw](https://github.com/sipeed/picoclaw), and [Hermes Agent](https://github.com/NousResearch/hermes-agent).

Mature, broadly useful changes will be contributed back to [upstream Actionbase](https://github.com/kakao/actionbase).

## How it is built

AI coding agents implement and test this project. Each change adds one behavior. Its contract is captured from the upstream documentation and the pinned reference server, then the same checks run against every backend that implements it. See [AGENTS.md](AGENTS.md) for the workflow.

## Build

Use JDK 25 and the included Gradle wrapper.

```sh
./gradlew -p agent-store-server installDist
```

Run local checks and the Redis, SlateDB/MinIO, and Kafka integration suites with the [verification harness](.agents/README.md).
