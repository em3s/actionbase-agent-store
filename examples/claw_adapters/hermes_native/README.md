# Hermes Agent native session runner

Build with `uv` and a regular, GIL-enabled CPython 3.14 interpreter.

```sh
examples/claw_adapters/hermes_native/build.sh /path/to/new-hermes-native
```

The installer verifies the official Hermes Agent v1.0.0 source archive by
SHA-256 and installs dependencies from the upstream lockfile.

Invoke `hermes-native` with no arguments. Run each turn in an isolated
request directory with its own `HOME`, `TMPDIR`, and XDG paths. Set
`HERMES_HOME` to a new child directory that the runner creates. Send one
JSON object on stdin with `message`, `prior`, `base_url`, and `tool_url`.
Both URLs must use loopback HTTP. The model uses Chat Completions at
`base_url` ending in `/v1`. The runner calls the scoped `conversation_stats`
tool through JSON-RPC at `tool_url`.

Use null `prior` for the first turn and the previous private `state`
for the next turn. The launcher returns one JSON line with `reply`,
`turnId`, and `state`. The state format is `hermes-1.0.0-snapshot-v1`
and carries the native session ID and completed native text messages.
It preserves tool calls and results with their matching IDs. Input is
limited to 256 KiB. The private checkpoint is limited to 128 KiB and
256 messages.

The runner uses Hermes's native `run_conversation` history interface
with local session persistence and session recall disabled. Its tool
surface contains only `conversation_stats`. Workspace memory edits,
attachments, compression, and interrupted turns are outside this runner.

```sh
python3 examples/claw_adapters/hermes_native/check.py /path/to/new-hermes-native/hermes-native
```

The loopback test runs two distinct Hermes processes with fresh scratch.
It checks that the second model request sequence gets the original tool
result without running the tool again or opening a native session database.

[Hermes Agent v1.0.0](https://github.com/NousResearch/hermes-agent/releases/tag/v1.0.0)
