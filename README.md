# Actionbase Agent Store

Actionbase Agent Store brings the data services built for people to AI agents.
Conversation is the first workload. An agent appends a turn through the
API. Kafka carries the event, Redis serves recent turns, and SlateDB keeps
durable history. The agent loop and the chat UI read the same ordered,
deduplicated turns.

PostgreSQL and Redis can cover storage and caching. Agent Store handles the
event delivery, replay, cache updates, and merged reads between those roles.
The goal is one primary database for the whole agent service.

Redis and SlateDB are the first storage backends. The
[HTTP contracts](contracts/README.md) show which behaviors are covered today.

## One data API for the agent loop and the chat UI

```mermaid
flowchart TB
    Runtimes["Example runtimes<br/>OpenClaw · nanobot · ZeroClaw<br/>NanoClaw · PicoClaw · Hermes Agent"]
    Chat["Chat UI"]
    subgraph Loop["Agent conversation loop"]
        Context["Load context"]
        Run["Run the model and tools"]
        Save["Save turn"]
        Context --> Run --> Save
        Save -->|Next turn| Context
    end
    Runtimes --> Context
    Context --> Store["Actionbase Agent Store<br/>One API · Ordered, deduplicated turns"]
    Save --> Store
    Chat -->|Read history| Store
    Store --> Redis[("Hot tier · Redis<br/>Recent-turn cache")]
    Store --> Slate[("Durable tier · SlateDB<br/>History on object storage")]
    Store -->|Publish turn| Kafka[("Kafka")]
    Kafka -->|Relay| Slate
```

- **Hot tier.** The agent loop is expected to find recent context in Redis.
  The store keeps only a bounded recent window in memory.
- **Durable tier.** SlateDB on object storage retains history for the chat UI
  and for recovery after a cache miss. This keeps long-term storage growth
  off the in-memory tier.
- **One read contract.** The store queries both tiers in parallel and returns
  the same ordered, deduplicated turn window to either client. If the 50 ms
  SlateDB read budget expires, Redis can satisfy the request when it covers
  every requested turn.
- **Service database.** The goal is to run an entire agent service on one
  primary database API, with no separate MySQL or PostgreSQL application
  database. That includes indexing, querying, durable updates, and recovery
  for both conversations and the service's other data.

Example integration targets include [OpenClaw](https://github.com/openclaw/openclaw),
[nanobot](https://github.com/HKUDS/nanobot), [ZeroClaw](https://github.com/zeroclaw-labs/zeroclaw),
[NanoClaw](https://github.com/nanocoai/nanoclaw), [PicoClaw](https://github.com/sipeed/picoclaw),
and [Hermes Agent](https://github.com/NousResearch/hermes-agent).

## Development approach

We use AI coding agents to implement and test this project. We add one
behavior at a time, capture its contract from the upstream documentation and
reference server, and run the same checks against Redis and SlateDB backed by
MinIO. Persistence checks include restarting the server.

We plan to contribute mature, broadly useful changes back to
[upstream Actionbase](https://github.com/kakao/actionbase).

Current coverage includes database and immutable-edge table lifecycle, alias
resolution, indexed immutable-edge writes and queries, and a conversation
pipeline with Kafka, Redis, and SlateDB. Full v3 API parity is in progress.

## Build

Use JDK 25 and the included Gradle wrapper.

```sh
./gradlew -p agent-store-server installDist
```

[Use the verification harness](.agents/README.md) for local checks and the
Redis, SlateDB/MinIO, and Kafka integration suites.

## Example: save a nanobot turn

[The runnable example](examples/nanobot_turn.py) uses nanobot's
`on_session_turn_persisted` hook to send one completed user and assistant
exchange to Agent Store. It reads the turn back through the same API a chat
UI would use. The example uses a stub model and a temporary nanobot SQLite
session.

Start the [test services](.agents/README.md) with a disposable Redis instance,
a SlateDB test bucket, and an existing Kafka topic. Enable conversation
writes on the built server. Use the same S3 credentials as in the harness.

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

The demo checks for HTTP 202 on append and prints the turn it reads back.
We also verified that the same turn is readable from SlateDB after a server
restart with an empty Redis cache.
