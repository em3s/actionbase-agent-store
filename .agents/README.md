# Agent verification harness

Use JDK 25 and set `JAVA_HOME`. The Gradle wrapper builds the `agent-store-server`
distribution. Storage and integration checks also require Bash, Python 3,
and curl. Run the wrapper from a fresh checkout:

```sh
./.agents/verify.sh --local
```

## Storage contracts

Start or provision a disposable Redis service and an S3-compatible object
store with an existing test bucket. Set endpoints for those services:

```sh
export ACTIONBASE_AGENT_STORE_REDIS_URI=redis://127.0.0.1:16379
export ACTIONBASE_AGENT_STORE_SLATE_URL=s3://actionbase-agent-store-test
export AWS_ENDPOINT=http://127.0.0.1:19000 AWS_REGION=us-east-1 AWS_ALLOW_HTTP=true
# Supply AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for your test store.
./.agents/verify.sh --storage
```

The storage suite uses loopback port 18880 by default. Set `ACTIONBASE_AGENT_STORE_PORT` if
that port is occupied.

## Integration contracts

Use a disposable Kafka broker with topic auto-creation disabled. Set
`KAFKA_HOME` to a Kafka 4.1 distribution and provide the broker address:

```sh
export ACTIONBASE_AGENT_STORE_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
./.agents/verify.sh --all
```

Set `ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI` if conversation tests should use a separate
disposable Redis instance. The integration runners use loopback ports
18882 through 18884, 18886, and 18887 by default.

## Test ownership

The harness delegates to the existing [HTTP contracts](../contracts/README.md).
They start and stop their own application processes and isolate fixture data
using unique Redis keyspaces or stream prefixes, SlateDB paths, Kafka topics,
and consumer groups. The caller owns the external services, topic and bucket
retention, and fixture cleanup. Delete only fixture resources from the current
run. Pass credentials through the environment and keep them out of logs.

When updating one capability, run its standalone contract against the pinned
reference and the Agent Store implementation. Run the shared storage suite before
shipping, and run the integration suites for changes to the Kafka or
conversation path.
