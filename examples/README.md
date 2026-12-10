# Run the chat demo with your agent runtime

Start the [Agent Store services](../README.md#example-save-a-nanobot-turn).
The chat demo includes nanobot by default. It runs each configured runtime
with a deterministic local model, loads context from Agent Store before a
turn, and saves the completed exchange through the same API.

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

Open `http://127.0.0.1:8090`. Send a message, then ask what you said. Reload
history to read the stored conversation through Agent Store.
To reopen a conversation after restarting the demo, pass its
`--member-id` and the last accepted turn as `--through-turn`.

The [browser contract](../contracts/README.md#optional-browser-contract)
accepts the same runtime flags and verifies that each runtime can continue
the conversation after a cold restart.
