# Run the chat demo with your agent runtime

The chat demo includes nanobot by default. Each configured runtime loads
saved context before a turn and saves the completed exchange. The default
backend is [Actionbase](../README.md#example-save-a-nanobot-turn). You can also
[run the demo with PostgreSQL](#run-with-postgresql). Choose **Local stub**
for a deterministic demo.

## Runtime setup

See the [runtime capability matrix](runtime-capabilities.md) for Actionbase
checks covering recovery, memory integration, and filesystem isolation.

| Runtime | Tested version | What to pass to `--runtime` |
| --- | --- | --- |
| [nanobot](https://github.com/HKUDS/nanobot/releases/tag/v0.5.0) | 0.5.0 | Built in. |
| [OpenClaw](https://github.com/openclaw/openclaw) | 2026.12.7 | `openclaw=<path to the openclaw executable>` |
| [ZeroClaw](https://github.com/zeroclaw-labs/zeroclaw/releases/tag/v0.9.0) | 0.9.0 | `zeroclaw=<path to the release binary>` |
| [PicoClaw](https://github.com/sipeed/picoclaw/releases/tag/v0.3.1) | 0.3.1 | `picoclaw=<path to the release binary>` |
| [Hermes Agent](https://github.com/NousResearch/hermes-agent/releases/tag/v1.0.0) | 1.0.0 | `hermes=<path to the installed Hermes Python interpreter>` |
| [NanoClaw](https://github.com/nanocoai/nanoclaw/releases/tag/v2026.11.0) | 2026.11.0 | `nanoclaw=<path to Docker>` |

For OpenClaw, use a compatible Node.js version. The demo was tested with
Node.js 26.

```sh
openclaw_dir=$(mktemp -d)
npm install --ignore-scripts --prefix "$openclaw_dir" openclaw@2026.12.7
export OPENCLAW_BIN="$openclaw_dir/node_modules/.bin/openclaw"
```

For Hermes, install the pinned source release with `uv sync --frozen` in
its own checkout. Use a regular, GIL-enabled CPython interpreter and pass
that checkout's virtual environment Python.

For NanoClaw, build the image from the repository root.

```sh
docker build -t actionbase-agent-store/nanoclaw-demo:2026.11.0 \
  examples/claw_adapters/nanoclaw
```

The NanoClaw turn runs in a fresh container with an isolated network and a
loopback model bridge. The container uses temporary scratch storage for its
mailbox and runtime files. Actionbase holds the saved workspace and conversation.

## Start the demo

Start the [Agent Store services](../README.md#example-save-a-nanobot-turn).
Set the executable paths for the runtimes you installed and pass those
flags to the demo. Each configured runtime appears in the selector, and
the chat attributes replies to the runtime that produced them.

```sh
uv run examples/nanobot_web.py --base-url http://127.0.0.1:8080 \
  --runtime "openclaw=$OPENCLAW_BIN" \
  --runtime "zeroclaw=$ZEROCLAW_BIN" \
  --runtime "picoclaw=$PICOCLAW_BIN" \
  --runtime "hermes=$HERMES_PYTHON" \
  --runtime nanoclaw=docker
```

Open `http://127.0.0.1:8090`. Choose **Local stub**, send a message, then ask
what you said. Press Enter to send or Shift+Enter for a newline. Reload
history to read the stored conversation through Agent Store.

Scroll to the top of the chat and select **Load older turns** to read
earlier saved exchanges. Each page is anchored to the same point in the
durable conversation, so new replies do not move the older pages. Paging
does not change the context sent to the model or the trace view.

### Run with PostgreSQL

Use an existing PostgreSQL database and a role that can create the
`agent_demo` schema and write its tables. The demo initializes its tables at
startup.

```sh
export ACTIONBASE_DEMO_POSTGRES_DSN='postgresql://127.0.0.1:5432/agent_demo'
uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 101
```

Use your private DSN when the database requires credentials. The demo writes
directly to PostgreSQL. The timeline shows PostgreSQL operations. The
Kafka, Redis, and SlateDB pipeline belongs to Actionbase, and the v3 Graph
Explorer is unavailable on PostgreSQL.

Use the same database and member ID to reopen a conversation. For a shared
process, use `--tenant NAME=MEMBER_ID` and the same optional
`--tenant-auth-file` as the Actionbase demo. PostgreSQL coordinates turn
writers by member by default. Add `--native-runtime nanobot` to persist and
restore completed native sessions, or use `--tenant-native-runtime` to choose
a supported runtime for each route. PostgreSQL uses the database connection
for admission and checkpoints. Native PicoClaw requires the
[pinned session runner](#resume-completed-picoclaw-sessions).

### Restore a completed nanobot session

Fixed nanobot scopes replay the exact private v1 checkpoint chain, including
completed tool calls and results. The host reads bounded pages of up to 16
checkpoints and 1 MiB, then restores the session in memory. Restoration can
cross turn 100 within a total of 4 MiB of checkpoint data, 2,048 native
messages, and a 15-second chain read deadline. The chat history view has its
own paging.

When a fixed live nanobot session reaches stock context pressure, nanobot
can summarize its completed prefix before asking the model to answer the
current message. The archive call has no tools. The summary is stored with
the accepted native checkpoint, and a fresh worker restores it with the
remaining native frames. Older exchanges stay available in chat history.
This path uses the completed-session checkpoint without a local memory
journal. Mixed native sessions, in-flight tool recovery, and provider-native
compaction use separate paths.

### Serve completed turns to another service

Start a dedicated loopback listener with `--service-auth-file FILE`, a fixed
`--native-runtime`, and an explicit member binding. Repeated
`--tenant NAME=MEMBER_ID` flags bind independent scopes to one process. A
standalone process can use the same flag once, or use `--member-id ID` and the
scope name `default`. The auth file is an owner-only JSON object mapping exactly
these scope names to distinct generated URL-safe bearer tokens of at least
43 characters. Keep it outside source control. The service listener serves
only the execution API.

For Actionbase, set the existing `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` and
`ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN` on the host and authority and configure
`--base-url`. With PostgreSQL, use `--backend postgres`, the optional
`psycopg[binary]==3.3.2` dependency, and `ACTIONBASE_DEMO_POSTGRES_DSN`.
Select `--service-provider demo` for the local fixture model or
`--service-provider live` with the live model environment described below.
Configure the pinned native launcher for the selected runtime as usual.

- Send `POST /agent-store/service/v1/scopes/{scope}/execute` with a JSON body
  containing `requestId` (32 lowercase hex characters), `throughTurn` (the last
  accepted turn, initially zero for a fresh member), and `message`. Use
  `Authorization: Bearer <scope-token>`. Persist the request ID, cursor, and
  message before sending and retain them unchanged on retries.
- Read `GET /agent-store/service/v1/scopes/{scope}/turns/{requestId}?turn=N` with
  the same credential and `N = throughTurn + 1`. This lookup does not execute
  the runtime. HTTP 200 returns `status: accepted`, `requestId`, `turn`,
  `eventId`, `runtime`, and public `messages` once both the exact accepted
  turn and its private native checkpoint are readable. An identical POST
  recovers the accepted result without rerunning the completed turn.
- HTTP 503 with `status: unknown` indicates unconfirmed delivery or an
  unavailable result. Read the exact receipt or retry the original POST.
  HTTP 400/413 with `status: not_sent` identifies local validation before
  execution. HTTP 409 identifies a rejected or interrupted attempt.
  An interrupted response reports whether managed changes were preserved.

JSON execution returns a final result. Run the
[scoped execution contract](../contracts/agent_execution.py) with
`uv run --no-env-file contracts/agent_execution.py`.

#### Bind multiple agents for one owner

For owner and agent routes, start the listener with `--service-auth-file FILE`
and one `--service-agent OWNER/AGENT=MEMBER_ID:RUNTIME` per agent. For example,
add these arguments to the service command alongside the backend and pinned
runtime settings.

```bash
--service-agent example-owner/planner=101:zeroclaw \
--service-agent example-owner/reviewer=102:zeroclaw
```

Owner and agent names are lowercase slugs of up to 32 characters, beginning
with a letter. Use distinct, stable positive signed 64-bit member IDs. Each
binding holds one logical conversation, with its own workspace, memory,
turn receipts, and native session state. Keep these bindings stable across
restarts and hosts.

The auth file uses a flat JSON object with exactly the configured keys,
such as `example-owner/planner` and `example-owner/reviewer`. Give each pair
its own generated bearer using the same file rules as above. The app
authenticates users, authorizes agent access, and keeps these bearers on the
server.

- Send execution requests to
  `POST /agent-store/service/v1/owners/{owner}/agents/{agent}/execute`.
- Retrieve an exact receipt with
  `GET /agent-store/service/v1/owners/{owner}/agents/{agent}/turns/{requestId}?turn=N`.

Use the same request and receipt contract described above. Select either
`--service-agent` bindings and the owner/agent routes or the separate
`/scopes/{scope}` configuration for a listener.

Use `POST /agent-store/service/v1/owners/{owner}/agents/{agent}/execute-if-unseen`
when replaying a saved request should only start work if the authority has no
prior record of that request ID for the agent. Send the same JSON body and
bearer as `/execute`. This route returns JSON and rejects
`Accept: text/event-stream` with HTTP 406.
The first durable claim can start execution. An already-recorded request or
unresolved admission returns HTTP 503 with `status: unknown` without restarting
prior work. Use the exact receipt GET above to recover an accepted result.
HTTP 409 rejects a conflicting request identity or cursor.

For crash recovery, add `&admission=1` to the exact receipt GET above and
send the same bearer. HTTP 404 with `status: unseen` confirms there is no
admission record for that request and the cursor is eligible. Only then send
the saved body to `/execute-if-unseen`. Its atomic claim closes the race
between lookup and dispatch. HTTP 503 with `status: recorded` confirms a
durable admission. Wait for the exact receipt or reconcile the saved request
as described below. HTTP 503 with
`status: unknown` leaves delivery uncertain. The GET without
`admission=1` retains its existing receipt behavior.

For a recorded ordinary request, `POST /reconcile` under the same service
route with the original `/execute` body and bearer. Reconciliation never
starts a model call. It can finish publishing an exact staged result for the
same request and returns HTTP 200 once its accepted receipt is readable.
If the authority confirms release or lease expiry and there is no recoverable
tool checkpoint, it can return HTTP 409 with `status: interrupted` and
`hasEffects`, preserving committed effects and the conversation cursor.
An unsettled outcome returns HTTP 503 with `status: unknown`. Use the
runtime's exact checkpoint recovery path for supported in-flight tool work.

Run `uv run --no-env-file contracts/service_reconcile.py --backend both`
to verify reconciliation against both authorities.

Run `uv run --no-env-file contracts/owner_agents.py` against a disposable
Actionbase authority and PostgreSQL database. Set the Actionbase session and
admission environment variables and the PostgreSQL DSN described above.
Use `--actionbase-url URL` if the authority listens on a different address
from `http://127.0.0.1:8080`.

##### Resume a saved nanobot tool result

For a fixed nanobot owner/agent binding with `--service-provider live`, opt in
with `--service-recover-nanobot OWNER/AGENT=read|write`. Choose one mode per
scope. It covers one managed read or write per turn on `USER.md` or
`memory/MEMORY.md`. Keep the same binding, mode, and configured model when
restarting the host.

After a worker exits, send `POST /resume-checkpoint` under the same owner/agent
route with the original JSON `requestId`, `throughTurn`, and `message`, and
the same agent bearer. The authority regrants the exact request only after
confirming lease expiry and a matching durable tool checkpoint. The new
process restores the saved result in memory and continues with tools disabled.
A saved write keeps its original workspace revision. The host uses no
persistent local session for this recovery.

Read the exact receipt for the final result. If recovery remains unconfirmed,
keep the original request and retry the exact recovery route. Use
`/reconcile` for ordinary recorded requests without this recovery profile.

Run `uv run --no-env-file contracts/service_resume_checkpoint.py --backend both --mode both --layout both`
against disposable authorities configured with a short admission lease.

Choose `--service-recover-nanobot OWNER/AGENT=chain` for one managed read
followed by one full-file write to the supported workspace documents.
The authority saves the read result at the first boundary and commits the
write with its result at the second. The same expired request can resume
from either boundary using `/resume-checkpoint`. After a saved read,
nanobot receives the original result and may call only the write that has
yet to commit. After a saved write, nanobot receives both results and
continues with tools disabled. The saved write keeps its original revision.

Run `uv run --no-env-file contracts/service_resume_chain.py --backend both --layout both --scenario all`
against disposable authorities configured with a short admission lease.

##### Read and replace an agent workspace

With owner/agent bindings, use `GET` or `PUT` on
`/agent-store/service/v1/owners/{owner}/agents/{agent}/workspace` without a
query string. The app authorizes the user for that agent and sends the
agent's configured bearer. The URL identifies one agent.

`GET` takes no body and returns HTTP 200 with `{revision, files}`. For a full
replacement, send
the same JSON shape with the current revision and the desired file map.
That map can contain `AGENTS.md`, `SOUL.md`, `IDENTITY.md`, `USER.md`, and
`MEMORY.md`. Omitted entries are removed. An empty string keeps a blank
file. Limits are 64 KiB of UTF-8 per file and 1,967,104 bytes per JSON body.
A successful `PUT` returns HTTP 200 with the new snapshot and the revision
incremented by one.

A stale revision returns HTTP 409 with `status: conflict`. Invalid
snapshots, including oversized files, return HTTP 400. A body over the
request limit returns HTTP 413. Both validation responses carry
`status: not_sent`. Invalid credentials return HTTP 401. If storage returns
HTTP 503 with `status: unknown`, read the current snapshot before retrying
the write. Responses use `Cache-Control: no-store`.

Run `uv run --no-env-file contracts/agent_workspace.py --backend both` with
the disposable Actionbase authority, tokens, and PostgreSQL DSN described
above.

##### Manage an agent's keyed memory

Use the configured owner/agent bearer on
`/agent-store/service/v1/owners/{owner}/agents/{agent}/memories`. The app
authorizes the user for the agent. The route uses the agent's fixed runtime
scope. Keyed entries are separate from the managed workspace `MEMORY.md` file.

- `GET` returns `{memories: [...]}`. Use an optional `query` for literal
  case-insensitive matching against key, content, or category, and `limit`
  from 0 to 100 (default 5). Results are ordered by most recent update.
  Use `?key=...` alone for an exact lookup, which returns zero or one entry.
- `POST` upserts a JSON `{key, content, category?}` and returns the current
  entry, including `createdAt` and `updatedAt`. The default category is `core`.
- `DELETE` takes a JSON body `{key}` and returns `{removed: true}` if the exact
  entry existed, or `{removed: false}` if it was already missing. Write
  requests use no query string.

Lengths are measured in UTF-8 bytes. Keys and categories allow up to 256
bytes, content up to 16 KiB, and JSON write bodies up to 128 KiB. Successful
requests return HTTP 200 with `Cache-Control: no-store`.

With fixed ZeroClaw `--service-agent` bindings, opt in to
`--service-keyed-memory` to offer one bounded, read-only
`agent_store__memory_get` call per turn. It takes `{key}` and returns
`{key, content, category}` or `{key, missing: true}`. An existing fixed
ZeroClaw statistics session can continue in this mode. Keep the flag
enabled when resuming a keyed-memory checkpoint.

Later lookups of a deleted key return `missing`. A result saved in an
earlier checkpoint remains part of that session's native history. The
service progress stream exposes only statistics tool notifications.

Run `uv run --no-env-file contracts/agent_memories.py --backend both` with
the disposable Actionbase authority, tokens, and PostgreSQL DSN described
above.

##### Allow an agent to read Calendar events

Use `--service-calendar-file FILE` with fixed ZeroClaw owner/agent bindings
and `--service-provider live`. The app authenticates users, authorizes
calendar reads for each agent, and owns callback receipts. Keep the JSON
file private. It maps selected `owner/agent` scopes to an operator-configured
`{url, token}`. Give each callback a separate generated bearer. Use HTTPS,
or HTTP on a literal loopback address for a local fixture.

The runtime can call `app__calendar_list` once per turn. It takes
`{date_from, date_to}` as ISO dates covering 1 to 31 days, inclusive.
The host sends a JSON `POST` to the configured URL with the callback bearer
and `{requestId, throughTurn, toolCallId, arguments}`. Return HTTP 200 with
`{events: [{title, start, end}]}`. Return up to 20 events for the authorized
date range. Start and end are both dates or both RFC 3339 timestamps. Titles
may use up to 256 UTF-8 bytes. The response has a 32 KiB limit.

The host may retry a transport or transient server failure once, with the
same body and a five-second deadline per attempt. The app should reuse the
receipt for that exact invocation. Once a turn completes, the native
checkpoint keeps the original tool result for session resume. Keep the
callback configured for that agent when reopening a Calendar checkpoint.
If the lease is interrupted before completion, the exact turn receipt can
return `unknown`. A callback response alone does not confirm completion.

Live progress can carry model text about calendar events. The service sends
no separate Calendar arguments or result frame in SSE.

Use the [pinned ZeroClaw runner](#resume-completed-zeroclaw-sessions) and the
disposable Actionbase authority, tokens, and PostgreSQL DSN described above.

```sh
uv run --no-env-file contracts/calendar_callback.py --backend both --runner "$zeroclaw_native"
```

##### Propose a timed Calendar event

Use `--service-calendar-proposal-file FILE` with fixed ZeroClaw owner/agent
bindings and `--service-provider live`. The private JSON file maps selected
`owner/agent` scopes to a trusted `{url, token}` callback. Use a separate
generated bearer for each scope, distinct from execution and Calendar read
credentials. Use HTTPS, or HTTP on a literal loopback address for a fixture.

A turn can make one `app__calendar_propose` call. The host sends a JSON
`POST` with the callback bearer and
`{requestId, throughTurn, toolCallId, arguments: {title, start, end}}`.
The title must be nonblank and at most 256 UTF-8 bytes. Start and end must
be RFC 3339 timestamps representing a positive elapsed duration of no more
than 24 hours. The only successful callback result is HTTP 200 with
`{status: "approval_required", approvalId}`, where `approvalId` is a
32-character lowercase hexadecimal string.

The host may retry a transport or transient server failure once with an
identical body. The app owns the pending proposal and reuses its receipt
for an exact retry. Reject changed arguments for the same invocation.
The service rejects malformed or declined replies and additional tool
calls. The app checks the exact accepted turn before presenting a proposal
for approval, and performs the external Calendar change after the user
approves. The native checkpoint records the proposal and its receipt.

Use the [pinned ZeroClaw runner](#resume-completed-zeroclaw-sessions) and the
disposable Actionbase authority, tokens, and PostgreSQL DSN described above.

```sh
uv run --no-env-file contracts/calendar_proposal.py --backend both --runner "$zeroclaw_native"
```

##### Deliver a Calendar approval result

The app delivers the result on the agent's fixed live ZeroClaw service
scope with Calendar proposals enabled. Use the same owner/agent bearer
and `POST /agent-store/service/v1/owners/{owner}/agents/{agent}/approval-result`.
Send exactly `{requestId, throughTurn, originRequestId, originTurn,
approvalId, outcome}`. Set `throughTurn` to the last accepted turn and
retain the request body for exact retries.

Derive `requestId` as the first 32 lowercase hexadecimal characters of
SHA-256 over the ASCII string
`approval-result-v1:<originRequestId>:<approvalId>`. Use the original
proposal's request ID, turn, and approval ID. The service checks those
coordinates against the accepted turn and its private native checkpoint
before execution. The typed outcome is `succeeded`, `denied`, `failed`, or
`unknown`. The next native turn uses the supplied outcome with tools disabled.

Use the existing exact receipt `GET` for the result request ID and
`turn = throughTurn + 1`. Retry delivery with the original body and ID.
A completed retry returns the accepted receipt. An invalid body returns
HTTP 400. A valid request with a mismatched proposal or changed outcome
returns HTTP 409. An unresolved result returns HTTP 503 with `status: unknown`.
To stop an admitted continuation, send the same body to
`POST /agent-store/service/v1/owners/{owner}/agents/{agent}/stop-approval-result`
using the same bearer. [Stop semantics](#stop-an-admitted-turn)

Use the [pinned ZeroClaw runner](#resume-completed-zeroclaw-sessions) and
disposable Actionbase and PostgreSQL services described above.

```sh
uv run --no-env-file contracts/approval_result.py --backend both --runner "$zeroclaw_native"
```

#### Preview live ZeroClaw text

With the [pinned ZeroClaw runner](#resume-completed-zeroclaw-sessions), set
`--service-live-progress --service-provider live` and configure fixed ZeroClaw
execution for every scope. Use a live model endpoint that streams actual model
output. Send the same authenticated POST with the exact
`Accept: text/event-stream` header. The server still returns JSON for auth
or input failures before execution. Without the flag, the SSE offer
returns HTTP 406 with `status: not_sent`. An open stream uses HTTP 200 with
`text/event-stream` and named frames with one JSON `data:` line each.

| Event | JSON data |
| --- | --- |
| `text_delta` | `{"text":"..."}`, emitted from actual runtime text events. |
| `tool_finished` | `{"name":"demo__conversation_stats","id":"...","success":true}`, emitted when the allowlisted native tool finishes. |
| `result` | The existing JSON result with `httpStatus`. An accepted result follows durable verification of the turn and its private checkpoint. |

Comment keepalives may occur. A stream delivers up to 64 progress frames
and 16,384 text characters as a contiguous prefix. After either bound
would be exceeded, the service sends only the terminal result. A broken
connection does not cancel execution. Use the exact receipt GET to recover
the final result after disconnect. For execution control, see
[Stop an admitted turn](#stop-an-admitted-turn). For the named read callback,
see [Calendar setup](#allow-an-agent-to-read-calendar-events). Progress replay
remains outside this profile. Run the
[progress contract](../contracts/agent_progress.py) with
`uv run --no-env-file contracts/agent_progress.py`.

#### Stop an admitted turn

Use the opt-in service listener with a fixed completed-native runtime and
turn admission. Send the original `requestId`, `throughTurn`, and
`message` as a JSON body. Use the same bearer as execution.

- Member scope uses `POST /agent-store/service/v1/scopes/{scope}/stop`.
- Owner and agent scope uses
  `POST /agent-store/service/v1/owners/{owner}/agents/{agent}/stop`.

Stop and the exact receipt GET return HTTP 200 with `status: stopped`,
`requestId`, `turn`, and `managedChangesPreserved` for a stopped attempt.
Retrying execution with the same body returns HTTP 409 with that receipt.
If completion won, Stop returns HTTP 200 with the exact accepted receipt
once it is readable. A changed request identity returns HTTP 409. A receipt lookup
while execution is in progress returns HTTP 503 with `status: unknown`.
Stop before a claim or after a released attempt also returns `unknown`.

Already-committed managed changes remain. Stop fences late results and
managed changes from the stopped attempt. The model process can keep
running and incur charges. For an open SSE preview, the terminal
`result` frame carries `httpStatus: 409` for a stopped attempt. The
listener suppresses further preview frames on its own streams once it
observes the stopped receipt.

The [service Stop contract](../contracts/service_stop.py) exercises
Actionbase with Redis, Kafka, and SlateDB, plus standalone PostgreSQL.
Set the Actionbase session and admission tokens and the isolated PostgreSQL
DSN described above.

```sh
uv run --no-env-file contracts/service_stop.py --backend both
```

## Workspace and restart recovery

Open **Workspace** in the inspector to edit `AGENTS.md`, `SOUL.md`,
`IDENTITY.md`, `USER.md`, and `MEMORY.md` in one panel. The panel refreshes
while the tab is visible and preserves unsaved edits. **Save** overwrites
the edited files in the latest snapshot and preserves other files. If
concurrent updates prevent a save, the editor keeps your draft so you can
try again. A workspace read failure stops the turn.

The workspace snapshot contains `revision` and `files`. With Actionbase,
the demo uses `GET` and `PUT /agent-store/v1/workspaces/{member}`. A fresh
runtime uses the saved profile and recent conversation as context. Use
synthetic content for demos.
In live mode, the selected model provider receives the turn context.

### Save memory from a runtime

In model-backed mode, nanobot uses its native `read_file`, `apply_patch`,
and `write_file` interfaces with Actionbase-backed workspace content.
Read access covers the five managed documents. Writes are limited to
`USER.md` and `memory/MEMORY.md` (shown as `MEMORY.md` in the editor).
The demo confirms the Actionbase revision before reporting a successful save.
The strict nanobot turn keeps the session in memory.

Hermes Agent uses its native memory tool to add, patch, and remove entries
in the saved workspace. PicoClaw can read, write, edit, and append
`USER.md` and `memory/MEMORY.md`, with one managed action per turn.
This memory integration covers those two files. PicoClaw's
[optional native session mode](#resume-completed-picoclaw-sessions)
stores completed session snapshots separately.

ZeroClaw uses `memory_store`, `memory_recall`, and `memory_forget` for
keyed entries in `agent_store.memory_entries`, with one managed action
per turn. The adapter uses literal matching and recency ordering.
Native ranking and automatic recall are outside this integration.
See the [capability matrix](runtime-capabilities.md) for verification scope.

### Browse managed tables

With Actionbase, open **Database** in the inspector and choose a table
under `agent_store`.
Expand **Table schema** for the v3 schema or a row to inspect its stored
properties.

- **workspace** creates, updates, or deletes one managed file at a time.
  Each operation checks the displayed revision.
- **memory_entries** lets you save or delete a ZeroClaw memory by key.
  Rows show the saved content and category.
- **conversation_turns** is browse-only. Use **Next** and **Previous** to
  page through the member's durable turns.

The browser uses the active demo member for each action.

Omit `--member-id` to open a new demo conversation. To reopen an existing
one after restarting, pass the member ID printed at startup as `--member-id`.
In Actionbase mode, the demo discovers the last accepted turn through
`GET /agent-store/v1/conversations/{member}/head`. If the turn is accepted
and the history is still catching up, the chat shows a waiting state. Use
**Reload history** to check again.

To serve multiple members from one demo process, repeat `--tenant` with
distinct route names and member IDs:

```sh
uv run examples/nanobot_web.py --tenant alpha=101 --tenant beta=202
```

Open `/tenants/alpha/` and `/tenants/beta/` at the printed local address. Each
route uses its own conversation, workspace, cursor, and trace. Keep route
names and member IDs the same when restarting the demo.

By default, run one demo writer per member. The demo trusts its local callers
unless you enable member login. A route name selects a member, and member IDs
scope the demo's data.

### Require a login per member

Pass `--tenant-auth-file` with an explicit `--member-id` or with one or more
`--tenant` options to enable HTTP Basic authentication. The file is a JSON
object keyed by decimal member ID. Give each configured member a distinct
`username` and a distinct generated URL-safe `password` of 43–128 characters.
Usernames are 1–64 ASCII characters, start with a letter or number, and can
also contain dots, underscores, and hyphens. Include exactly the member IDs
served by the process. Use a regular file owned by the demo user with
permissions `0600` or stricter.

The following commands create a private file with fresh credentials for two
members and start the shared demo.

```sh
auth_file="$(mktemp)"
python3 - "$auth_file" <<'PYTHON'
import json
import secrets
import sys

with open(sys.argv[1], "w", encoding="utf-8") as file:
    json.dump({
        "101": {"username": "alpha", "password": secrets.token_urlsafe(32)},
        "202": {"username": "beta", "password": secrets.token_urlsafe(32)},
    }, file)
PYTHON
uv run examples/nanobot_web.py --tenant alpha=101 --tenant beta=202 --tenant-auth-file "$auth_file"
```

Open a member's URL and enter the credentials from the private file at the
browser prompt. The member check covers the page and assets, along with
direct requests to `api/state`, `api/turns`, `api/workspace`, `api/explorer`,
and `api/trace` under the same route. Missing or invalid credentials return
`401`. Valid credentials for another member return `403`. For standalone
use, keep only that member's entry and start with `--member-id` and
`--tenant-auth-file`.

For hosted use, terminate HTTPS at a reverse proxy, preserve the
`Authorization` header, and keep Agent Store off public ingress. The demo
checks for the loopback `Host` and, when present, a matching `Origin`. Validate
same-origin requests at the proxy before forwarding them with the demo's
loopback `Host` and rewriting any present `Origin` to the matching loopback
origin. The demo login enforces member scope on demo routes.

The browser contract compares authenticated standalone and shared layouts.
It checks that requests without the right credentials cannot read or change
member data and that authorized browser behavior matches across layouts.
Use the same prerequisites as the
[optional browser contract](../contracts/README.md#optional-browser-contract).

```sh
uv run --no-env-file contracts/hosted_tenant_browser.py --kafka-bin "$KAFKA_HOME/bin" --bootstrap 127.0.0.1:19092
```

### Coordinate writers across demo processes

On Actionbase, opt in when independent demo processes need to write for the
same member. Configure them to use the same Agent Store authority. Give
that authority and every participating demo process the same private token
before startup.
For a disposable local setup, generate the token in the shell launching them.

```sh
export ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN="$(openssl rand -hex 32)"
```

The token stays on the hosts. Browser login remains a separate setting.
Agent Store admits one turn attempt at a time for the member before the demo
calls the model. The demo sends heartbeats to renew ownership while the turn
runs. Other members can proceed independently. The usual HTTP conversation
append is disabled while coordination is enabled. See the
[coordinated writer contract](../contracts/README.md#coordinated-conversation-writers)
for deadlines and recovery behavior.

### Recover one in-flight nanobot read

Use a fresh member with nanobot 0.5.0 and a configured live model.
[Live model configuration](#use-a-live-model)

For Actionbase, give the demo and Agent Store the same
`ACTIONBASE_AGENT_STORE_SESSION_TOKEN` and
`ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN` before startup. Keep both tokens on the hosts.

```sh
uv run examples/nanobot_web.py --member-id 106 --native-runtime nanobot \
  --recover-nanobot-read
```

For PostgreSQL, configure the private DSN and permissions from
[Run with PostgreSQL](#run-with-postgresql). PostgreSQL handles admission
and checkpoint storage through the database connection.

```sh
uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 106 --recover-nanobot-read
```

This mode allows one managed `read_file` call per turn for `USER.md` or
`memory/MEMORY.md`. Once the repository acknowledges the private checkpoint,
the same request can resume with the saved result without repeating the
tool. An interruption before that acknowledgment can require another read.

After an unconfirmed send, keep the tab open. If the demo stopped, restart
it at the same URL with the same member and model. After the previous
writer's lease expires, resend the unchanged message in that tab to reuse
its request ID. A direct client must retry the original request body and ID. The retry uses the saved read result even if the
workspace file has since changed.
[Read recovery contracts](../contracts/README.md#one-recoverable-nanobot-read)

### Recover one in-flight nanobot write

Use the same fixed nanobot and live model setup as
[Recover one in-flight nanobot read](#recover-one-in-flight-nanobot-read).
Pass `--recover-nanobot-write` instead. The only tool is `write_file`, which
replaces `USER.md` or `memory/MEMORY.md` in full.

```sh
uv run examples/nanobot_web.py --member-id 107 --recover-nanobot-write
```

```sh
uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 107 --recover-nanobot-write
```

The repository commits the file replacement and private tool result together.
After an unconfirmed send, retry the unchanged request with the same request
ID once the prior writer's lease expires. If the write committed, the retry
resumes with the saved tool result and reports the original workspace revision.
If another request takes over first, the old turn stays interrupted and the
committed workspace change remains in place.

### Resume completed PicoClaw sessions

The default PicoClaw demo restores recent chat as context. The experimental
native session mode restores PicoClaw's retained messages and summary from
its latest completed turn. It covers one direct text session using PicoClaw
v0.3.1's legacy context manager. Attachments and in-flight work are outside
this scope.

Build the [request-scoped launcher](claw_adapters/picoclaw_native/README.md)
with Go 1.25.11. The build verifies the pinned upstream source before applying
the session adapter.

```sh
runner_dir="$(mktemp -d)"
examples/claw_adapters/picoclaw_native/build.sh "$runner_dir/picoclaw-native"
```

Set the same session token on Agent Store and the demo, then start with a
fresh member. Pass the launcher to `--runtime` for this mode.

```sh
uv run examples/nanobot_web.py --member-id 101 --native-runtime picoclaw \
  --runtime "picoclaw=$runner_dir/picoclaw-native"
```

For a shared demo, replace `--member-id` with distinct `--tenant` routes.
Reopen the same members after restart. The session token alone still selects
nanobot. Unset it for the default multi-runtime demo. The
[PicoClaw snapshot contract](../contracts/README.md#completed-picoclaw-sessions)
covers token setup, upgrade requirements, and recovery checks.

### Resume completed OpenClaw sessions

Build the [pinned OpenClaw 2026.12.7 launcher](claw_adapters/openclaw_native/README.md)
with Node.js 24.16 or later and npm. The build verifies the official npm
tarball with SHA-512.

```sh
openclaw_native_dir="$(mktemp -d)/openclaw"
examples/claw_adapters/openclaw_native/build.sh "$openclaw_native_dir"
```

Start with a fresh member and keep the same member and runtime when reopening
a session. For Actionbase, start the
[Agent Store services](../README.md#example-save-a-nanobot-turn) and set the
same private `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` on Agent Store and the
demo. For PostgreSQL, configure the private DSN and schema permissions as
described in [Run with PostgreSQL](#run-with-postgresql). Run the command for
your backend.

```sh
uv run --no-env-file examples/nanobot_web.py --member-id 505 \
  --native-runtime openclaw --runtime "openclaw=$openclaw_native_dir/openclaw-native"

uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 505 \
  --native-runtime openclaw --runtime "openclaw=$openclaw_native_dir/openclaw-native"
```

This mode uses OpenClaw for every turn and exposes only the read-only
`conversation_stats` tool. Each turn starts a fresh process and scratch
directory. The private checkpoint stores up to 256 entries and 128 KiB
of completed native text history, including tool calls and results.
OpenClaw initializes machine configuration and credential migration
metadata inside scratch. The demo discards that directory after the turn.

For managed Markdown memory, start the standard demo with the OpenClaw CLI
from [Runtime setup](#runtime-setup). In model-backed mode, its `memory_get`
reads line excerpts and its `write` and `edit` tools update the managed
`USER.md` and `MEMORY.md` documents.

#### OpenClaw memory in a live agent service

Use the pinned launcher with a fixed OpenClaw owner/agent binding and
`--service-provider live`. Add `--service-openclaw-memory OWNER/AGENT` for
each scope that should have access to its managed `USER.md` and
`MEMORY.md`. Requests use the [owner/agent service API](#bind-multiple-agents-for-one-owner).

Each turn can make one allowlisted tool call. The model can read with
`memory_get`, replace a file with `write`, or update matching text with
`edit`. The host stages changes until it has verified the exact call
and result in the completed native frame. It then commits the workspace
change under the admitted turn owner and only if the expected workspace
revision still matches. A completed checkpoint retains its tool history
across worker restarts. This profile supports completed turns only.

Run the contract against disposable Actionbase and PostgreSQL authorities
with an isolated Redis conversation prefix.

```sh
uv run --no-env-file contracts/service_openclaw_memory.py --backend both --layout both \
  --runner "$openclaw_native_dir/openclaw-native"
```

### Resume completed Hermes Agent sessions

Build the [Hermes Agent v1.0.0 launcher](claw_adapters/hermes_native/README.md)
with `uv` and a GIL-enabled CPython 3.14. The build verifies the upstream
source archive by SHA-256 and installs from its lockfile.

```sh
hermes_native_dir="$(mktemp -d)/hermes"
examples/claw_adapters/hermes_native/build.sh "$hermes_native_dir"
```

Start with a fresh member and reuse it after restart. For Actionbase, start
[Agent Store](../README.md#example-save-a-nanobot-turn) and set the same
private `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` on Agent Store and the demo.
For PostgreSQL, use the [database setup](#run-with-postgresql).

```sh
uv run --no-env-file examples/nanobot_web.py --member-id 606 \
  --native-runtime hermes --runtime "hermes=$hermes_native_dir/hermes-native"

uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 606 \
  --native-runtime hermes --runtime "hermes=$hermes_native_dir/hermes-native"
```

Each turn uses a fresh Hermes process. The private checkpoint carries its
native session ID and up to 256 messages and 128 KiB of completed text
history, including `conversation_stats` calls and results. The fixed mode
exposes only that read-only tool. Use the standard Hermes adapter for
[managed memory](#save-memory-from-a-runtime).

### Resume completed ZeroClaw sessions

Build the [pinned ZeroClaw 0.9.0 runner](claw_adapters/zeroclaw_native/README.md)
and start with a fresh member. For Actionbase, set the same private
`ACTIONBASE_AGENT_STORE_SESSION_TOKEN` on Agent Store and the demo. For
PostgreSQL, use the [database setup](#run-with-postgresql).

```sh
zeroclaw_native="$(mktemp -d)/zeroclaw-native"
examples/claw_adapters/zeroclaw_native/build.sh "$zeroclaw_native"

uv run --no-env-file examples/nanobot_web.py --member-id 707 \
  --native-runtime zeroclaw --runtime "zeroclaw=$zeroclaw_native"

uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 707 \
  --native-runtime zeroclaw --runtime "zeroclaw=$zeroclaw_native"
```

Each turn uses a fresh process and a temporary native session file. The
private checkpoint retains up to 256 history entries and 128 KiB of
completed text history, including read-only `conversation_stats` calls
and results. The demo passes chat input verbatim, including whitespace and
leading slashes. Use the standard ZeroClaw adapter for
[managed memory](#save-memory-from-a-runtime).

### Run the Browser Use catalog

Install Google Chrome and prepare a Python environment for the pinned runner.

```sh
browser_use_env="$(mktemp -d)/venv"
uv venv "$browser_use_env"
uv pip install --python "$browser_use_env/bin/python" 'browser-use==1.0.12' 'playwright==1.65.2'
```

Use a fresh member. For Actionbase, start the [Agent Store services](../README.md#example-save-a-nanobot-turn)
and set the same private `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` on Agent Store
and the demo. For PostgreSQL, use the [database setup above](#run-with-postgresql).
Run one of the following commands.

```sh
uv run --no-env-file examples/nanobot_web.py --member-id 404 \
  --native-runtime browser-use --browser-use-python "$browser_use_env/bin/python"

uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 404 \
  --native-runtime browser-use --browser-use-python "$browser_use_env/bin/python"
```

In **Local stub**, send `Open the synthetic catalog.` and then
`Continue to the selected item details.` Each step starts a fresh Chrome
profile. The second restores the selected item from the private checkpoint.
The trace shows the browser read and the Browser Use tool calls and results.

The fixture uses a deterministic model and a read-only loopback site. It
accepts only the two sample prompts. Live chat, external sites, login
credentials, and work in flight are outside this mode.

### Use different native runtimes in one demo

With a session token on the demo and its Agent Store authority, repeat
`--tenant-native-runtime NAME=nanobot|picoclaw` for named `--tenant` routes.
Use a separate fresh member for each route.

```sh
uv run examples/nanobot_web.py \
  --tenant alpha=101 --tenant beta=202 \
  --tenant-native-runtime alpha=nanobot --tenant-native-runtime beta=picoclaw \
  --runtime "picoclaw=$runner_dir/picoclaw-native"
```

Unmapped routes inherit `--native-runtime`, which defaults to nanobot when
the session token is set. If any route selects PicoClaw, pass the pinned
session runner as `--runtime picoclaw=EXECUTABLE`. Keep each member on its
assigned runtime when reopening a session. This setup supports recovery of
completed turns with the same runtime for each member. Switching runtimes
within one member's history and resuming work in flight are outside this mode.

### Switch native runtimes within one conversation

Use a fresh member and the pinned PicoClaw launcher built above. For
Actionbase, set `ACTIONBASE_AGENT_STORE_SESSION_TOKEN` and
`ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN` to the matching private values on
the demo and Agent Store hosts before starting them.

```sh
uv run examples/nanobot_web.py --member-id 303 --mixed-native \
  --runtime "picoclaw=$runner_dir/picoclaw-native"
```

For PostgreSQL, set your private DSN as described in
[Run with PostgreSQL](#run-with-postgresql). The database coordinates turn
admission and stores the native checkpoints.

```sh
uv run --no-env-file --with 'psycopg[binary]==3.3.10' examples/nanobot_web.py \
  --backend postgres --member-id 303 --mixed-native \
  --runtime "picoclaw=$runner_dir/picoclaw-native"
```

Alternate between nanobot and PicoClaw in the runtime selector. Each resumes
its own native state and receives completed user and assistant messages from
turns handled by the other runtime. Native state and tool history stay with
their originating runtime. Reopen the same member with `--mixed-native` after
a restart. Use `--mixed-native` on its own when selecting a native mode.

### Check local state isolation on macOS

`examples/strict_workspace.py` starts a process under a macOS Seatbelt
filesystem policy. The process and its children can read required OS files
and explicitly allowed installation directories. They can write to fresh
temporary scratch and to the listed OS devices. The kernel denies file
content reads and writes outside the corresponding allowlists. The
launcher removes its scratch directory when the process exits.

Use an absolute interpreter path from a prepared environment. Supply read
roots for the interpreter, its packages, the demo code, and any local
runtime binaries and libraries that the process needs:

```sh
(
  cd /private/tmp
  python3 "$DEMO_ROOT/examples/strict_workspace.py" \
    --read-root "$DEMO_ROOT" --read-root "$PYTHON_INSTALLATION" \
    -- "$DEMO_PYTHON" "$DEMO_ROOT/examples/nanobot_web.py"
)
```

Keep persistent application state outside those read roots and leave
`ACTIONBASE_AGENT_STORE_TRACE_FILE` unset so the demo uses in-memory traces.
The profile applies to local subprocesses. Docker-launched runtimes use
their own container isolation.

### Verify recovery and tool calls

| Check | Passing evidence |
| --- | --- |
| Fresh workspace | Save a synthetic marker in each supported file. A fresh runtime receives all five markers. After an edit, the next fresh runtime receives the new revision. |
| Empty workspace and read failure | An empty member shows an unconfigured workspace. A workspace read failure results in zero model requests and zero appended turns. |
| Cold conversation recovery | After persistence, expire the member's Redis cache and restart the demo against the same store. History reloads in order and the next turn uses the restored context. |
| Member scope | Two disposable members with distinct markers each see their own workspace, history, and tool results. |
| Single and shared demo processes | With identical fixture inputs, compare each runtime's standalone and shared-process transcript, rendered reply, failure and retry behavior, and tool outcomes. |
| Tool observability | Match the read-only tool call and result in **Agent & tools** to the following model request. |

## Inspect a turn

For the Actionbase pipeline, set `ACTIONBASE_AGENT_STORE_TRACE_FILE` to the
same absolute JSONL path in the Agent Store, external worker, and web demo
environments before starting them. Use a private local file, for example
`mktemp` with a restrictive umask. Embedded workers use the server's setting.

**Timeline** shows elapsed time. **Logs** shows wall-clock timestamps.
Both views separate the request path from the data pipeline.
**Agent & tools** shows the runtime that handled the turn, its model calls,
and recorded tool calls. Expand a call to inspect its arguments and result.
The inspector keeps tabs for the last 100 turns. **History** shows
standalone reads such as **Reload history**.
Select a row to inspect the payload or details observed at that step.
The demo records model requests and replies, the Actionbase HTTP request,
and the returned turn window. Server and worker records add Kafka
partitions and offsets, Redis outcomes, and SlateDB durability. Keep the
demo local. Its panel can display the text of your conversation.

For a cache-expiry demo, set
`ACTIONBASE_AGENT_STORE_CONVERSATION_CACHE_TTL_SECONDS=10` on the Agent
Store server before starting it. Send a message and reload history while
the turn is cached. After ten seconds without a new turn, reload again.
The new read shows a Redis miss and a SlateDB hit for the same history.
The default TTL is one hour. The browser contract's `--expire-cache`
option checks this sequence without deleting the Redis key.

## Use a live model

Set `ACTIONBASE_DEMO_API_KEY` in `.env.local` at the repository root. Git
ignores this file. Start the demo with both environment files:

```sh
uv run --env-file .env --env-file .env.local examples/nanobot_web.py \
  --base-url http://127.0.0.1:8080 --port 8090
```

OpenAI is the default when the server has a key. To override the
`gpt-5.4-mini` model or the `https://api.openai.com/v1` endpoint, set
`ACTIONBASE_DEMO_MODEL` or `ACTIONBASE_DEMO_API_BASE` in the server environment.
Select **Local stub** to run an offline turn.

For a runtime that offers `conversation_stats` in **Agent & tools**, try
“Use the conversation statistics tool to summarize the last three turns.”
The tool reads message counts from the context already loaded for the turn.

The [browser contract](../contracts/README.md#optional-browser-contract)
accepts the same runtime flags and verifies that each runtime can continue
the conversation after a cold restart.
