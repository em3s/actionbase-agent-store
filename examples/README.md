# Run the chat demo with your agent runtime

Start the [Agent Store services](../README.md#example-save-a-nanobot-turn).
The chat demo includes nanobot by default. Each configured runtime loads
context from Agent Store before a turn and saves the completed exchange
through the same API. Choose **Local stub** for a deterministic demo.

## Runtime setup

See the [runtime capability matrix](runtime-capabilities.md) for verified
recovery, memory integration, and filesystem isolation by runtime.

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

## Workspace and restart recovery

Open **Workspace** in the inspector to edit `AGENTS.md`, `SOUL.md`,
`IDENTITY.md`, `USER.md`, and `MEMORY.md` in one panel. The panel refreshes
while the tab is visible and preserves unsaved edits. **Save** overwrites
the edited files in the latest snapshot and preserves other files. If
concurrent updates prevent a save, the editor keeps your draft so you can
try again. A workspace read failure stops the turn.

The editor uses `GET` and `PUT /agent-store/v1/workspaces/{member}`. The
snapshot contains `revision` and `files`. A fresh runtime uses the saved
profile and recent conversation as context. Use synthetic content for demos.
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
PicoClaw's dated notes and session files are outside this integration.

ZeroClaw uses `memory_store`, `memory_recall`, and `memory_forget` for
keyed entries in `agent_store.memory_entries`, with one managed action
per turn. The adapter uses literal matching and recency ordering.
Native ranking and automatic recall are outside this integration.
See the [capability matrix](runtime-capabilities.md) for verification scope.

### Browse managed tables

Open **Database** in the inspector and choose a table under `agent_store`.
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
The demo discovers the last accepted turn through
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

Run one demo writer per member. Member IDs scope the local demo's data.
Use the routes in a trusted local environment. A route name selects a
member for the demo. Hosted services need to authenticate the user and
enforce which member they can read and write.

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

Set `ACTIONBASE_AGENT_STORE_TRACE_FILE` to the same absolute JSONL path in
the Agent Store, external worker, and web demo environments before starting
them. Use a private local file, for example `mktemp` with a restrictive
umask. Embedded workers use the server's setting.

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
