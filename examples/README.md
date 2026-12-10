# Run the chat demo with your agent runtime

Start the [Agent Store services](../README.md#example-save-a-nanobot-turn).
The chat demo includes nanobot by default. Each configured runtime loads
context from Agent Store before a turn and saves the completed exchange
through the same API. Choose **Local stub** for a deterministic demo.

## Runtime setup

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
loopback model. The container needs no mounted project or session data.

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
To reopen a conversation after restarting the demo, pass its
`--member-id` and the last accepted turn as `--through-turn`.

## Inspect a turn

Set `ACTIONBASE_AGENT_STORE_TRACE_FILE` to the same absolute JSONL path in
the Agent Store, external worker, and web demo environments before starting
them. Use a private local file, for example `mktemp` with a restrictive
umask. Embedded workers use the server's setting.

**Timeline** shows elapsed time. **Logs** shows wall-clock timestamps.
Both views separate the request path from the data pipeline.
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

**OpenAI API** is the default on localhost and HTTPS. Open the API settings
to enter a key and change the URL or model. The default URL is
`https://api.openai.com/v1`. A custom URL must implement OpenAI Chat Completions.
Settings entered in the browser last until the page reloads. The key is
excluded from conversation history and traces.

For a server-managed configuration, set `ACTIONBASE_DEMO_API_KEY`,
`ACTIONBASE_DEMO_MODEL`, and optionally `ACTIONBASE_DEMO_API_BASE` in the
web demo's environment. Use **Local stub** for an offline turn.

The [browser contract](../contracts/README.md#optional-browser-contract)
accepts the same runtime flags and verifies that each runtime can continue
the conversation after a cold restart.
