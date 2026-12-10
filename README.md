# Actionbase Agent Store

Actionbase Agent Store is a data pipeline for AI agent applications, built on
Actionbase v3. An agent appends a turn through one call. The store publishes it to Kafka,
updates Redis for the next turn, and persists it through a relay to SlateDB
for chat history and recovery. The agent loop and the chat UI read the same
ordered, deduplicated turns through one API. Applications ask for turn
windows and append events. The store handles both storage tiers behind that
contract.

PostgreSQL and Redis can provide durable storage and a fast cache. With that
setup, each service still owns event delivery, replay after failures, cache
updates, and the merge between recent data and durable history. Agent Store
packages that pipeline with a tested contract. The longer-term goal is a
primary database for the whole agent service, starting with conversations.

Redis and SlateDB are the first storage backends. The
[HTTP contracts](contracts/README.md) show which behaviors are covered today.

## One data API for the agent loop and the chat UI

```mermaid
flowchart TB
    Runtimes["Example runtimes<br/>OpenClaw · nanobot · ZeroClaw<br/>NanoClaw · PicoClaw · Hermes Agent"]
    Chat["Chat UI"]
    subgraph Loop["Agent conversation loop"]
        Read["Actionbase · Read context<br/>Merge turns and deduplicate by event ID"]
        Act["Run the model and tools"]
        Write["Actionbase · Save the turn"]
        Read --> Act --> Write
        Write -->|Next turn| Read
    end
    Runtimes --> Loop
    Chat -->|Same read API · Browse older turns| Read
    Read -->|Parallel read| Redis[("Hot tier · Redis<br/>Recent-turn cache")]
    Read -->|Parallel read| Slate[("Durable tier · SlateDB<br/>Conversation history")]
    Write -->|Publish and wait for acknowledgement| Kafka[("Kafka")]
    Write -->|Cache after Kafka acknowledges| Redis
    Kafka -->|Relay persists before committing offset| Slate
    Slate --> Objects[("Object storage")]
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
