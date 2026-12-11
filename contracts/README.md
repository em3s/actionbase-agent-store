# Actionbase Agent Store v3 HTTP contracts

Use upstream commit `e0a0fb9` as the wire reference. Capture HTTP requests and
observed responses, then run each contract against each implementation as that
capability becomes available. The contracts use a running HTTP server and
Python 3's standard library.

The [v3 route inventory](v3-routes.txt) includes database, table and alias metadata, vertex, edge and
multi-edge mutations and reads, query execution, prepared queries and aliases,
and the generic datastore descriptor. HBase-specific datastore administration,
queue v1 and aggregation v1 are outside this surface.

The demo host's runtime boundary defines required state operations by feature
and deployment topology. [Runtime adapter contract](runtime-adapter.md)

## Immutable-edge append and scan

`immutable_edge.py` exercises database and table creation, unordered bulk
append, sorted indexed scan and cursor pagination. It checks descriptor and
mutation response fields, scan order and envelope, and the HTTP 400 responses
for unsupported immutable-edge schemas, GET and POST point lookup, and row
update/delete. The [indexed range contract](#immutable-indexed-ranges)
covers deletion through the separate scan endpoint.

The synchronous append check uses a separate source partition and exercises the
upstream `lock` and `force` query parsing rules on a SYNC table, including
case, common Boolean spellings, first values, bare flags, and invalid values.
It verifies that rejected requests add no rows and that accepted writes remain
readable after restart. ASYNC mode and forced WAL behavior are outside this check.

Run against a disposable instance. Each seed creates a fresh database and a
table in that database's storage namespace. The fixture is retained so it can be
read again after restarting the server against the same storage.

```sh
python3 contracts/immutable_edge.py check --base-url http://127.0.0.1:8080
database=$(python3 contracts/immutable_edge.py seed --base-url http://127.0.0.1:8080)
# Restart the server against the same durable storage and reopen the same namespaces.
python3 contracts/immutable_edge.py verify --base-url http://127.0.0.1:8080 --database "$database"
```

The baseline scenarios are derived from
`server/src/test/kotlin/com/kakao/actionbase/server/api/graph/v3/ImmutableEdgeE2ETest.kt`
and the indexed-scan pagination contract in
`website/src/content/docs/api-references/query.mdx` at the reference commit.
An offset is opaque. The checker passes it back to the server that issued it.

## Run both Agent Store backends

Start Redis and an S3-compatible service with a test bucket, then build the
Agent Store server distribution. Run the same contract against both backends and
restart each server process to verify that the previously written rows are
still readable.

```sh
export ACTIONBASE_AGENT_STORE_REDIS_URI=redis://127.0.0.1:16379
export ACTIONBASE_AGENT_STORE_SLATE_URL=s3://actionbase-agent-store
export AWS_ENDPOINT=http://127.0.0.1:19000 AWS_ALLOW_HTTP=true AWS_REGION=us-east-1
# Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for the local test service.
bash contracts/run_first_slice.sh
```

The runner uses Java 25 via `JAVA_HOME`, Python 3 and curl. It defaults to port
18880, configurable via `ACTIONBASE_AGENT_STORE_PORT`, and accepts the installed launcher as
its optional positional argument. Each run isolates fixture data in a unique
Redis keyspace and SlateDB path, which are reused across that run's restarts.
The runner stops the server processes it starts and leaves the external
services and their fixture data available for inspection.

## Database and table reads

`metadata_read.py check` creates databases and immutable-edge tables in reverse
name order, then checks descriptor reads, sorted collections, status filters,
empty table collections, and HTTP 404 for missing individual resources.
`verify --prefix` repeats the reads against preexisting fixture records. The
dual-backend runner uses both modes to test the same metadata after restart.

Add `--with-inactive` on a server supporting metadata PUT to seed inactive
records and test their visibility. On the reference baseline:

```sh
python3 contracts/metadata_read.py check --with-inactive --base-url http://127.0.0.1:18731
```

## Kafka relay

Run against a disposable Kafka broker and the same SlateDB test bucket.
Configure `JAVA_HOME` and the SlateDB/AWS environment as above. Point
`--kafka-bin` to the `bin` directory of a Kafka 4.1 distribution.

```sh
python3 -B contracts/kafka_relay.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The runner creates an isolated single-partition topic, consumer groups, and
SlateDB path. It checks the committed next offset after successful
application, then reads the rows after a server restart with the relay
disabled. A fresh group reads the same Kafka record from offset zero to
exercise replay after the original write is durable. The Kafka end offset
must stay unchanged during replay.

The runner then puts a different payload under the same event ID and sends a
valid record behind it. It checks that health reports HTTP 503, the next
committed offset stays at the conflicting record, and neither later record
changes the stored rows. The runner prints topic and log details and stops
the Agent Store processes it started. Kafka and SlateDB fixtures are retained for
inspection.

## Conversation reads

Set `ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI` and the SlateDB/AWS environment for the test
services. The runner seeds an isolated Redis Stream prefix and SlateDB path
using the test-only `SeedConversation.java`, then starts the Agent Store listener.
No HTTP write operation is used to create the fixtures.

```sh
export ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI=redis://127.0.0.1:16379
python3 -B contracts/conversation_read.py
"${JAVA_HOME}/bin/java" --class-path 'agent-store-server/build/install/actionbase-agent-store/lib/*' \
    contracts/ConversationReadDeadline.java
```

The HTTP contract covers full contiguous windows, reader overlap and
deduplication, Redis-only and SlateDB-only windows, member isolation, query
validation, and retryable failures for gaps and conflicts. The deadline
contract uses latch-controlled readers to verify concurrent reads and the
50 ms SlateDB fallback. A complete Redis window succeeds after the SlateDB
reader is cancelled, and a partial Redis window returns 503.

### Durable conversation history

Use `GET /agent-store/v1/conversations/{member}/history` for backwards
pagination of durable display turns. The first page defaults to the current
durable head. `limit` defaults to 16 and accepts 1 through 16. The response
contains `throughTurn`, `beforeTurn`, and chronological `turns`. Keep the
same `throughTurn` and pass the returned exclusive `beforeTurn` to fetch the
older page. A null cursor ends pagination.

Pages exclude hot-only writes and newer writes beyond the pinned anchor.
A page is at most 1 MiB. The service keeps its newest contiguous rows within
that bound and returns HTTP 413 if the first row cannot fit. Missing durable
rows or an anchor above the durable head return HTTP 503. A zero anchor
returns an empty page. Responses use `Cache-Control: no-store`.

The raw storage endpoint follows the trusted `/turns` interface and returns
its generic display payload. It does not read private native checkpoints.
A web application authorizes the member before routing and projects only
the fields it displays. A numeric cursor selects rows within that member's
history.

With isolated Redis, Kafka, and SlateDB services, run:

```sh
python3 -B contracts/conversation_history.py --kafka-bin "$KAFKA_HOME/bin"
python3 -B contracts/conversation_history.py --storage redis
```

The Redis storage variant seeds the same durable history using the
configured disposable `ACTIONBASE_AGENT_STORE_REDIS_URI`. It runs the
history endpoint without a Redis hot cache or Kafka.

## Conversation writes

Run with the Redis and SlateDB settings above and an isolated Kafka test
broker with topic auto-creation disabled. The contract uses a missing topic
to verify that an unacknowledged write returns HTTP 503 and leaves Redis
untouched.

```sh
python3 -B contracts/conversation_write.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

On the healthy topic, the contract checks the Kafka key and event envelope,
the one-hour Redis TTL, and a two-turn Redis cap. Identical retries do not
extend the TTL. An identical retained turn reports `cached: true`; a turn
older than the retained window reports `cached: false`.

The contract removes its own test stream and verifies the same conversation
from SlateDB across a server restart and Kafka replay. It also checks that
a conflicting reuse of an event ID by the same member returns 503, stops the relay at that
record, and leaves existing turns unchanged. The fixture retains the Kafka
topic, SlateDB data, and server logs for inspection.

Run the member-scoped event identity contract against the same services:

```sh
python3 -B contracts/conversation_event_scope.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

Two members can reuse an application event ID while each retains its own
turns. Exact same-member replays preserve the existing row. A same-member
conflict, including reuse at another turn, prevents the entire apply batch
from committing. The fixture verifies those outcomes after a cold restart.

To also verify an upgrade from the global event marker, pass
`--previous-server /path/to/previous/bin/actionbase-agent-store`. Stop old
writers and relay workers before upgrading. Use the current version for all
writers and workers when resuming writes so every apply checks scoped receipts.

## Coordinated conversation writers

Enable the [coordinated writer mode](../examples/README.md#coordinate-writers-across-demo-processes)
to let independent demo processes use the same member through one Agent Store
authority. Agent Store keeps request ownership and recovery state in the private
`agent_store.turn_attempts` table. Admission precedes the model call. A competing
attempt for the same member is blocked before it can call the model. Managed
workspace and ZeroClaw memory writes from the turn require its active claim.

The authority sets the deadline. The default lease is 75 seconds, and the
demo sends a heartbeat about every third of the lease. Set
`ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS` on the authority to choose
a lease from 1 to 3,600 seconds.

A live owner can release a failed run after verifying that it was effect-free
and Actionbase recorded no managed mutation. After expiry, an effect-free
attempt can be retried with the same request ID. If Actionbase recorded a
managed effect, recovery marks the attempt interrupted and preserves the
stored effects. A new request with a distinct ID can then proceed at the
same next turn number. An older running attempt with no recorded lease
keeps its claim until the exact owner renews it or can safely release it.

Exact retries can recover a durably staged response after the lease ends
without rerunning the model or managed writes. If completed nanobot
sessions are also enabled, the staged event includes the native checkpoint.

Publication waits for Kafka acknowledgment, and the relay applies the event
asynchronously. Recovery after an uncertain Kafka submission may publish the
same event ID again. The relay deduplicates by member and event ID.

Use the disposable Kafka, Redis, and SlateDB setup from the
[external worker contract](#external-kafka-worker). The cross-process fixture
uses two demo processes, a local test model, and a generated admission token.
It checks contention before the model call, independent progress for another
member, one native workspace write, rejection of stale workspace and keyed
memory writes, and release after a model failure before tool execution. It
also checks exact receipt replay after a lost reply and after a cold restart
with the scoped Redis streams removed.

```sh
uv run --no-env-file contracts/cross_process_admission.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The crash fixture uses the same services and requires the S3 test bucket to
be reachable before startup. It checks that heartbeats keep a live owner
past the initial deadline, then uses `SIGKILL` to test takeover before a
managed write and stable interruption after one. It checks that the saved
write survives cold restart without duplication and that a read-only
outcome check leaves a live successor's ownership intact.

```sh
uv run --no-env-file contracts/admission_crash_lease.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 --browser-channel chrome
```

The browser flag also checks the interruption notice and the next send.
Use `--baseline` with a matched pre-lease build to reproduce the earlier
behavior, where owner process loss blocks subsequent attempts.

## Database lifecycle

`metadata_lifecycle.py check` verifies database comment and active-state
updates, activation filters, active-child protection, and deletion of an
inactive database. It checks that a missing database returns 404 for PUT
and 204 for DELETE. The dual-backend runner repeats the lifecycle reads
after restarting to verify persisted changes and deletes.

On a server supporting table PUT, `--with-inactive-child` also verifies
that an inactive child remains accessible after deleting its inactive
parent. That case runs against the v3 reference baseline:

```sh
python3 -B contracts/metadata_lifecycle.py check --with-inactive-child --base-url http://127.0.0.1:18731
```

## Table lifecycle

`table_lifecycle.py check` verifies comment and active-state updates,
listing filters, graph rejection while the table or parent is unavailable,
and metadata deletion. It recreates the table at the original datastore
address and checks that the written edges return with the new descriptor.
The dual-backend runner repeats the reads after restarting the server,
and exercises database deletion with an inactive child descriptor.

## Alias lifecycle and resolution

`alias_lifecycle.py check` covers metadata CRUD, same-name table/alias guards,
database isolation, and reads and writes through an active alias. It verifies
that a valid retarget changes the graph target and that active aliases block
deactivation of their target tables. The dual-backend runner repeats the
metadata and graph reads after restart.

Agent Store stores alias retarget metadata even if the target is missing or inactive.
Graph requests resolve only the current active target and return HTTP 400 for
an unresolved alias. The upstream process can retain its previous warm
binding or read a synthetic empty label in those cases. Use `--reference`
to check the shared contract against the reference baseline while excluding
that graph behavior.

```sh
python3 -B contracts/alias_lifecycle.py check --reference --base-url http://127.0.0.1:18731
```

## Immutable indexed ranges

`immutable_ranges.py check` verifies `ranges` on immutable indexed GET scans.
Use index fields in order. A composite request can constrain leading fields
with equality and use `eq`, `lt`, `lte`, `gt`, `gte`, or inclusive `bt` on
its final constrained field. For example, `group_key:eq:a;rank:bt:1,2`
selects one group and the inclusive integer interval. The contract covers
ascending and descending indexes, integer and string boundaries, ties,
nullable rows, and cursor pagination.

The same fixture checks range DELETE on immutable indexed edges. DELETE requires
`start`, `direction`, and a `limit` from 1 to 1,000. It removes rows in index
order within the requested partition and range, returning the number removed.
The limit can split an equal-value group. Rows replaced with different values
after selection are skipped by the atomic delete, and the remaining rows are
verified again after restart.

The Agent Store returns HTTP 400 for malformed or unsupported ranges. It
accepts an identical repeated predicate and rejects conflicting predicates
on the same field. A cursor must match the scanned index and partition.
If it precedes a new lower bound, reading starts at that bound. If it reaches
or passes the upper bound, the response is empty. Upstream handles some
malformed inputs and range changes differently. Use `--reference` to check
the shared valid-input behavior against the pinned reference.

```sh
python3 -B contracts/immutable_ranges.py check --reference --base-url http://127.0.0.1:18731
```

## Mutable EDGE insert and point reads

`mutable_edge.py check` covers plain mutable EDGE tables, synchronous
`INSERT` through `POST /edges` and `POST /edges/sync`, and point reads
through GET and POST `/edges/get`. Endpoints are long or string values.
The fixture checks typed values, nullable properties, and source-major
lookup order with missing edges omitted. Identical or older inserts return
`IDLE`. A newer insert, or an insert with different properties at the same
version, replaces the stored edge. The dual-backend suite repeats the reads
after restarting.

Mutable table indexes, groups, caches, and point filters are outside this
contract. Agent Store also rejects the `UPDATE` and `DELETE` mutation types in
this slice. Run the shared behavior against the reference baseline with
`--reference`:

```sh
python3 -B contracts/mutable_edge.py check --reference --base-url http://127.0.0.1:18731
```

## External Kafka worker

To run the Kafka worker separately, set
`ACTIONBASE_AGENT_STORE_KAFKA_RELAY_MODE=external` on the SlateDB server
and supply `ACTIONBASE_AGENT_STORE_APPLY_TOKEN` in both processes. Use the
same Kafka bootstrap servers, topic, and consumer group in both shells.
Start the worker against the running server.

```sh
export ACTIONBASE_AGENT_STORE_APPLY_URL=http://127.0.0.1:8080
agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store worker
```

For a worker on another host, use an HTTPS apply URL.

`external_worker.py` starts Agent Store with the Kafka relay in external
mode, then starts a separate worker process to apply events through the
authenticated internal HTTP endpoint. It uses an isolated Kafka topic,
consumer group, Redis prefix, and SlateDB path. Configure the same test
services as the [conversation write contract](#conversation-writes):

```sh
python3 -B contracts/external_worker.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The contract verifies that a public POST is acknowledged and cached before
the worker starts. A cold read has no durable turn at that point. An
unauthorized worker exits without committing its Kafka offset. A worker
with the correct token retries using the same group, commits only after
a durable HTTP acknowledgment, and leaves the Kafka topic unchanged.
The contract also checks authenticated replay and a cold SlateDB read
after restarting Agent Store.

## Workspace state and conversation recovery

`GET /agent-store/v1/workspaces/{memberId}` reads one member's workspace.
An empty workspace has revision `0` and an empty `files` object. Send the
current revision and full file map to `PUT` on the same path. An update
replaces the file set and returns the new revision. Omitted files are
removed. A stale revision returns `409`.

The accepted filenames are `SOUL.md`, `MEMORY.md`, `USER.md`,
`IDENTITY.md`, and `AGENTS.md`. Values are strings with a 64 KiB UTF-8
limit per file and a 2 MiB limit for the encoded HTTP request.

Startup provisions the managed v3 database `agent_store`. The workspace
API saves one mutable edge per member in `workspace`. The worker saves
durable turns in the immutable `conversation_turns` table. Use the same
member ID as in the demo to inspect both tables.

```sh
api=http://127.0.0.1:8080/graph/v3/databases/agent_store/tables
member=101
curl -fsS "$api/workspace/edges/get?source=$member&target=workspace"
curl -fsS "$api/conversation_turns/edges/scan/by_turn?start=$member&direction=OUT&limit=10"
```

In the workspace edge, the version is the workspace revision. The nullable
string properties `soul`, `memory`, `user`, `identity`, and `agents` preserve the
difference between missing files and blank files. The turn index orders
rows by turn number. Each turn has `turn`, `event_id`, and a
JSON-encoded `payload` property. Use the workspace and conversation
APIs for writes. The managed names are reserved. Generic graph writes
and schema changes to these tables return `403`.

Stop writers from the earlier release before upgrading. The first read
or write for an existing workspace moves its prior storage record to
the managed table in one atomic operation and preserves its revision.
Startup fails if existing metadata already claims the database name.

The dual-backend suite runs `workspace_storage.py` on Redis and SlateDB
backed by MinIO. It checks exact UTF-8 text, blank and omitted files, member
isolation, validation, one winner for concurrent writes at the same
revision, and a legacy row migration. Graph reads check the stored edges
before and after restarting.

`GET /agent-store/v1/conversations/{memberId}/head` returns
`{"throughTurn": N}`, the highest durable or broker-admitted turn
number. A new conversation returns `0`. This recovery call uses the
configured relay group's committed offsets and a bounded Kafka read.
A broker outage, retention gap, or exceeded recovery bound returns
`503`. Use a noncompacted topic with nontransactional producers so
pending offsets remain contiguous. A recovered turn can still be pending
apply and temporarily unavailable to the turn-window endpoint.

The external worker contract checks a workspace revision race for one
member while another member writes independently. It interleaves turns from
both members in one Kafka partition, clears both Redis streams, and restarts
the server with the worker stopped. Each member's head reflects its own
pending turns. Once the worker applies the records, the exact conversation
windows, heads, workspace files, and committed offset survive restart.

## Completed nanobot sessions

This experimental mode restores completed nanobot messages, tool calls, and tool
results after a cold restart. It supports one standalone demo process or a
shared demo process with multiple member routes. Each member must start with an
empty conversation and use nanobot for every turn. Native resume requires a
contiguous chain. Missing checkpoints, legacy history, and mixed runtimes stop
resume. In-flight tool recovery and repeating tool actions are outside this
contract.

Use the SlateDB, Redis, and Kafka setup from the [chat demo](../README.md#try-the-chat-demo).
Generate a disposable token and pass it to the Agent Store server and every demo
process before starting them. Keep the token on the hosts. The browser does not
need it.

```sh
export ACTIONBASE_AGENT_STORE_SESSION_TOKEN="$(openssl rand -hex 32)"
```

Start the demo without `--runtime`. Use `--member-id` with a fresh member for a
standalone process, or repeat `--tenant NAME=MEMBER_ID` with distinct fresh
members for a shared process. Reuse those IDs after restart. Leave the token
unset for the default display-history behavior.

The private `agent_store.session_checkpoints` table stores native checkpoint
rows. The authorized host looks up an exact checkpoint by member, runtime,
format, turn, and event ID. Fixed nanobot hosts can page completed-v1 records
with `GET /agent-store/internal/v1/sessions/{member}/nanobot-chain?throughTurn=T`
and the trusted session bearer. Each page returns `throughTurn`, the next
`beforeTurn` cursor, and chronological `checkpoints`. Keep the same anchor
and pass the cursor as an exclusive bound until it is null. Pages contain
at most 16 records and 1 MiB. An unapplied anchor, missing record, or mismatched
checkpoint fails the page. Public conversation and generic graph reads expose
display state only. Recovery is bounded to 2,048 native messages and 4 MiB of
restored session data. A completed turn has a 128 KiB limit and the session
header has a 64 KiB limit.

The private-page contract seeds each disposable store directly and checks
authorization, size limits, exact records after a cold restart, and traversal
beyond 100 turns with an anchor that stays fixed across a later append.

```sh
python3 -B contracts/nanobot_chain.py --storage redis
python3 -B contracts/nanobot_chain.py --storage slatedb
```

With the [browser contract prerequisites](#optional-browser-contract), run the
storage and browser checks. Each fixture manages its own token and uses a
local test model where needed.

```sh
python3 -B contracts/session_checkpoint.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
uv run --no-env-file contracts/native_nanobot_browser.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The storage contract checks authorization, public projections, replay, and cold
recovery. The browser contract compares native tool context across standalone
and shared processes and checks recovery with Redis conversation entries cleared.

## One recoverable nanobot read

The [opt-in demo mode](../examples/README.md#recover-one-in-flight-nanobot-read)
stores a private checkpoint after one managed `read_file` call finishes and
before the next model call on Actionbase or PostgreSQL. Recovery requires the
same admitted request ID and input after lease expiry. The new owner resumes
from the saved tool result. Before the durable boundary, another read may be
necessary.

Use the [external worker test services](#external-kafka-worker) and a
launcher built with tool checkpoint support. The
[storage contract](turn_tool_checkpoint.py) checks checkpoint authorization,
fencing, cold recovery, and publication only when the turn completes.

```sh
python3 -B contracts/turn_tool_checkpoint.py \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The Chrome fixture uses a deterministic local model endpoint. On both
backends it kills the demo after the checkpoint is saved, restarts the demo,
and changes the workspace value. It retries the original request after
lease expiry. The fixture checks that the model gets the prior tool result
without another tool call, the chat gains one turn, a separate member stays
isolated, and public projections omit the private checkpoint.

The Actionbase branch also restarts Agent Store and clears the member's
Redis stream. The PostgreSQL branch keeps the database running and checks
that the checkpoint survives the demo crash, the database clock expires
the lease, and completion clears the owner and in-flight checkpoint. It
checks that the PostgreSQL-only demo sends no requests to Actionbase.
[Browser contract](nanobot_inflight_browser.py)

Set `ACTIONBASE_DEMO_POSTGRES_DSN` to an
[isolated test database](../examples/README.md#run-with-postgresql).
Run both branches to compare their recovered conversations.

```sh
uv run --no-env-file contracts/nanobot_inflight_browser.py \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 \
  --backend both --browser-channel chrome
```

## One recoverable nanobot write

The separate [`--recover-nanobot-write` mode](../examples/README.md#recover-one-in-flight-nanobot-write)
allows one authenticated `write_file` call that replaces `USER.md` or
`memory/MEMORY.md` in full. The current owner and expected workspace
revision must match. The store commits the replacement and private result
together and increments the revision once, even for identical content.
After lease expiry, the same request resumes with the original result
and revision. Retrying a completed request returns the original receipt.
Other managed effects keep their existing interruption behavior.

Use the same [Actionbase test services](#external-kafka-worker) and isolated
`ACTIONBASE_DEMO_POSTGRES_DSN` as for [read recovery](#one-recoverable-nanobot-read).
The direct contracts check owner fencing, atomic replacement and checkpoint
storage, and exact replay.

```sh
python3 -B contracts/turn_tool_write_checkpoint.py \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
uv run --no-env-file contracts/postgres_inflight_store.py
```

The Chrome fixture kills the demo after it commits the write. It reuses the
original request in the same tab after the lease expires. It checks one
workspace revision, one completed turn, the original receipt on duplicate
delivery, and the same recovered transcript on both backends.
[Browser contract](nanobot_inflight_write_browser.py)

```sh
uv run --no-env-file contracts/nanobot_inflight_write_browser.py \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 \
  --backend both --browser-channel chrome
```

## Completed PicoClaw sessions

The [scoped launcher](../examples/README.md#resume-completed-picoclaw-sessions)
runs PicoClaw's post-turn summarization inline. The replacement snapshot
contains its summary and retained native messages, including completed tool
context. Recovery reads the exact snapshot for the latest accepted turn from
the private `agent_store.session_checkpoints` table. The checkpoint and its
display turn share one event ID. The ordinary conversation API serves the
display turn.

Use the same host-only `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` setup as for
[completed nanobot sessions](#completed-nanobot-sessions), with a fresh member
and PicoClaw for each turn. An older publishing authority or relay worker
rejects the new snapshot format. Upgrade both before enabling it.

The fixture compares native tool continuation and the compacted summary and
retained tail against the stock PicoClaw v0.3.1 executable. With `--browser`,
it checks private same-event storage and cold restore in standalone and
shared demo processes. It also drives native compaction at the stock threshold
and checks that the generated summary is saved and that both the summary and
the exact retained message tail return after a cold restart. Use the
[browser contract prerequisites](#optional-browser-contract).

```sh
uv run --no-env-file contracts/native_picoclaw_browser.py \
  --stock "$PICOCLAW_BIN" --runner "$runner_dir/picoclaw-native" --browser \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

### Fenced durable history

```sh
python3 -B contracts/conversation_tail.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

The private tail requires both the admission and session credentials and the
live owner of the member's admitted turn. The admitted watermark anchors
backwards paging with an exclusive cursor. A page returns the matching native
checkpoint and its newer durable display turns, or a display page and the
cursor to continue looking. A head present only in Kafka or the Redis cache
returns HTTP 503 until durable apply. The contract checks this storage
behavior with both formats and a cold restart. This contract covers the durable
read boundary.

## Shared native sessions by tenant

A [shared demo](../examples/README.md#use-different-native-runtimes-in-one-demo)
can select nanobot for one member and PicoClaw for another through the same
Agent Store authority. The session token enables private checkpoints for both.
Each member restores completed turns from its own runtime and history.

The browser fixture compares shared and standalone layouts. It checks cold
recovery of each member's native tool context, rejects cross-member access
and wrong-runtime sends, and checks that native checkpoint data stays private.
Use the [browser contract prerequisites](#optional-browser-contract).

```sh
uv run --no-env-file contracts/heterogeneous_native_browser.py \
  --runner "$runner_dir/picoclaw-native" --kafka-bin "$KAFKA_HOME/bin" \
  --bootstrap 127.0.0.1:19092
```

## External worker batch apply

`external_worker_batch.py` uses the same external worker services, with
`ACTIONBASE_AGENT_STORE_KAFKA_BATCH_SIZE` set to three for the test worker.
It publishes three conversation turns to one partition before starting the
worker, then observes one ordered request to the authenticated
`/agent-store/internal/v1/apply-turns` endpoint through a loopback proxy.
The proxy holds the successful response so the test can read all three
durable turns while the Kafka offset is still uncommitted. Releasing the
response allows the worker to commit the batch.

The contract also submits an invalid batch and a batch with a conflicting
existing event after a valid new turn. Both requests must leave that new
turn absent. A valid submission and replay then produce one durable turn
that is still readable after restart.

```sh
python3 -B contracts/external_worker_batch.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

## Optional browser contract

The browser contract runs the [agent chat demo](../examples/README.md)
against the real external Kafka worker, Redis, and SlateDB. Build the Agent
Store distribution and configure the same test services as the
[external worker contract](#external-kafka-worker). Set `JAVA_HOME` to JDK 25,
`ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI` to the disposable Redis URI,
and `ACTIONBASE_AGENT_STORE_SLATE_URL` and the AWS environment for the
disposable SlateDB bucket. Install the browser and run the contract explicitly:

```sh
uv run --with 'playwright==1.65.2' python -m playwright install chromium
uv run contracts/nanobot_web.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

Use `--browser-channel chrome` to run with an installed Google Chrome.
The contract uses loopback ports 18910 and 18911 by default. Set
`--store-port` and `--demo-port` if those ports are occupied.

By default the contract runs nanobot. Add the [installed runtimes](../examples/README.md#runtime-setup)
with repeatable `--runtime NAME=EXECUTABLE` flags. Use `--only NAME` to
select one runtime. Each runtime gets a separate Kafka topic and conversation.
`--switch-runtimes` takes all five external runtime mappings and switches
among all six runtimes in a single browser conversation. It restarts the
demo and Agent Store halfway through and checks that each runtime receives
the shared context and that every stored turn identifies its runtime.

The browser sends two messages and waits for the external worker to commit
both turns. The fixture removes its Redis stream, restarts Agent Store and
the demo, and verifies both turns with the cache still empty. A third
message must receive a reply based on the restored transcript. The model runs
locally. The nanobot contract uses a local OpenAI-compatible fixture to check
server-managed model settings after restart. The browser dependency is used
only by this explicit command.

### Native OpenClaw checkpoints

The direct contract exercises typed checkpoints, rejects invalid private
state, and checks the stored checkpoint after Kafka apply and a cold
Actionbase restart. Build an Agent Store distribution with OpenClaw
checkpoint support and configure the disposable
[Kafka, Redis, and SlateDB services](#external-kafka-worker).

```sh
python3 -B contracts/openclaw_checkpoint.py \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

For the browser contract, use the
[pinned detached OpenClaw launcher and local demo setup](../examples/README.md#resume-completed-openclaw-sessions)
and set `ACTIONBASE_DEMO_POSTGRES_DSN` to an
[isolated PostgreSQL database](../examples/README.md#run-with-postgresql).

```sh
uv run --no-env-file contracts/openclaw_native_browser.py --layout both \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --runner "$openclaw_native_dir/openclaw-native" \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 --browser-channel chrome
```

The fixture runs the same chat in standalone and shared demo processes
on each backend. It invokes the real read-only conversation stats tool
once per member and restarts the demo and browser before asking OpenClaw
to continue. It checks the exact prior tool result in the resumed model
request, typed private state, tenant isolation, and identical display.
The PostgreSQL branch checks that its unusable Actionbase origin receives
no traffic. If the Playwright installation lacks a bundled Node.js,
set `PLAYWRIGHT_NODEJS_PATH` to an installed Node.js executable.

### Native Hermes Agent checkpoints

Build the [pinned Hermes runner](../examples/README.md#resume-completed-hermes-agent-sessions).
Configure the [Actionbase test services](#external-kafka-worker) and set
`ACTIONBASE_DEMO_POSTGRES_DSN` to an
[isolated test database](../examples/README.md#run-with-postgresql).

```sh
uv run --no-env-file contracts/hermes_native_browser.py --layout both \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --runner "$hermes_native_dir/hermes-native" \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 --browser-channel chrome
```

The fixture runs standalone and shared demos on each backend. It invokes
the native `conversation_stats` tool once per member. After restarting
the demo and browser, it checks that the next model request receives the
exact private result without another tool call. It also checks member
isolation, matching transcripts, and zero Actionbase traffic in PostgreSQL
mode.

### Native ZeroClaw checkpoints

Build the [pinned and patched ZeroClaw 0.9.0 runner](../examples/README.md#resume-completed-zeroclaw-sessions).
Configure the [Actionbase test services](#external-kafka-worker) and set
`ACTIONBASE_DEMO_POSTGRES_DSN` to an
[isolated test database](../examples/README.md#run-with-postgresql).

```sh
python3 -B contracts/zeroclaw_checkpoint.py \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
uv run --no-env-file contracts/zeroclaw_native_browser.py --layout both \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --runner "$zeroclaw_native" \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 --browser-channel chrome
```

The browser fixture checks the fixed single-shot mode with standalone and
shared demos on both backends. The native v2 session preserves the exact
browser text, including leading slashes, line breaks, and surrounding
whitespace. After restart, it supplies the same private tool call ID and
read-only statistics result without invoking the tool again. The fixture
also checks member isolation and zero Actionbase traffic in PostgreSQL mode.
The standard adapter continues to handle keyed memory.

Against the disposable authorities, run
`uv run --no-env-file contracts/zeroclaw_tool_history.py --backend both --runner "$zeroclaw_native"`.
It verifies six service turns on Actionbase and PostgreSQL, with a service restart
after turn three and the original tool call and result preserved without reissuing the tool.

### Browser Use on Actionbase and PostgreSQL

Install Chrome and the pinned Browser Use interpreter using the
[Browser Use setup](../examples/README.md#run-the-browser-use-catalog).
The standalone contract runs the catalog and details steps in separate
worker processes and checks tool observations and malformed checkpoint
rejection.

```sh
python3 contracts/browser_use_runtime.py --python "$browser_use_env/bin/python"
```

For the backend contract, configure the disposable
[Kafka, Redis, and SlateDB services](#external-kafka-worker) and set
`ACTIONBASE_DEMO_POSTGRES_DSN` to the isolated PostgreSQL database
described in the [PostgreSQL setup](../examples/README.md#run-with-postgresql).
Supply an Agent Store launcher that includes Browser Use checkpoint support.

```sh
uv run --no-env-file contracts/browser_use_backend.py \
  --server agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store \
  --browser-use-python "$browser_use_env/bin/python" \
  --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092 \
  --browser-channel chrome
```

Two authenticated members run the same catalog and details prompts on
each backend. The contract reopens each member in a fresh Chrome context
and restarts the demo between steps. On Actionbase it also restarts Agent
Store and clears the members' hot Redis streams. It verifies the exact
private selection survives, rejects an out-of-order prompt and peer
credentials, and checks that public history and traces omit the selection.
The PostgreSQL branch points the demo at an unusable Actionbase origin
and checks that it receives no requests. The fixture covers the fixed
synthetic workflow in Local stub mode. Use `--layout standalone` to run the
same steps with one member at the root URL, or `--layout both` to compare
standalone and shared displays. Use `--store-port` and `--demo-port` if
loopback ports 29637 and 29638 are occupied.

### Same member in two browser tabs

```sh
uv run --no-env-file contracts/same_member_browser.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

With the same disposable Kafka, Redis, and SlateDB services, this contract
runs both standalone and shared demo layouts. Two browser contexts submit
identical messages at the same cursor. One send succeeds and the other
receives `409`. Reload preserves the rejected draft for an explicit retry.
The contract then discards one successful response at the browser boundary
and verifies Reload recovers the saved turn without another model call or
Kafka event. Editing the draft before Reload leaves the original send intact
and preserves the edited text once history reloads. The contract checks the
original request identities in durable v3 rows,
cold restart recovery, and isolation from a second member. The default
loopback ports are 18912 through 18914. Use `--store-port`, `--demo-port`,
and `--peer-port` to select alternatives.

### Single and shared demo processes

Run the parity check with the five external runtimes configured in
[Runtime setup](../examples/README.md#runtime-setup):

```sh
uv run contracts/stateless_workspace.py --parity --native-memory --kafka-bin "$KAFKA_HOME/bin" \
  --runtime "openclaw=$OPENCLAW_BIN" --runtime "zeroclaw=$ZEROCLAW_BIN" \
  --runtime "picoclaw=$PICOCLAW_BIN" --runtime "hermes=$HERMES_PYTHON" \
  --runtime nanoclaw=docker
```

This compares the same runtime in a standalone demo process and a shared
two-member process. The fixture uses
deterministic model responses and synthetic workspace files. It compares
the conversation transcript, rendered Markdown, failed-send and retry
behavior, and normalized tool outcomes. It exercises simultaneous requests
for the two members and checks recovery after a demo and store restart with
the fixture's Redis cache removed.

The paired `--parity --native-memory` flags also exercise nanobot's
managed file tools. One member reads and patches an existing `USER.md`.
Another writes a new `USER.md`. Both verify their own result in the editor,
the workspace API, and the v3 edge. The fixture checks that a write to
`AGENTS.md` is rejected and that the saved memory survives restart.
In both topologies, each member also saves and recalls a Hermes memory,
writes and reads a PicoClaw workspace document, and stores and recalls
a keyed ZeroClaw memory. The OpenClaw checks cover managed writes and
edits, followed by bounded `memory_get` reads after restart. The fixture
checks the saved v3 values and cold recovery using the same inputs and
configuration in both topologies.
Live model providers can return different wording or take different amounts
of time.
