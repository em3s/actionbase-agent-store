# Actionbase Agent Store

Actionbase Agent Store is an Actionbase v3 data service designed to be the
primary database for AI agent applications. It starts with conversation
storage and retrieval, including recent-turn reads and durable event
processing. The goal is to cover the database capabilities an agent service
relies on across its whole application, from run state and workflow records
to durable updates, indexing, querying, and recovery. That includes workloads
currently served by PostgreSQL.

Redis and SlateDB are the first storage backends. The
[HTTP contracts](contracts/README.md) show which behaviors are covered today.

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
