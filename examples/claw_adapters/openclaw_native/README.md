# OpenClaw native session runner

Install the pinned OpenClaw 2026.12.7 package with Node.js 24.16+ and npm.

```sh
examples/claw_adapters/openclaw_native/build.sh /path/to/new-openclaw-native
```

The installer verifies the official npm tarball with SHA-512 before installing.
The launcher uses the release's public in-memory SessionManager and its pinned
embedded runner, and owns a native GatewayScheduler for the lifetime of the
MCP connection.

Invoke `openclaw-native` with no arguments. Run each turn in a fresh private
directory with request-local `HOME`, `OPENCLAW_HOME`, `OPENCLAW_STATE_DIR`,
`TMPDIR`, and `OPENCLAW_CONFIG_PATH`. The trusted host config supplies
`local/demo-model` over loopback HTTP and one loopback MCP server named
`demo`, with an explicit tool filter and matching `demo__` aliases. Disable
plugins, tool search, and automatic workspace context injection.

Send one UTF-8 JSON object on stdin with `message` and `prior`. Use null
for a fresh session or the previous turn's private `state`. A successful
runner returns one JSON line with `reply` and `state`. The checkpoint format
is `openclaw-2026.12.7-snapshot-v1`. It retains a linear native text session,
MCP calls and results, and bounded compaction entries. It drops native
extensions, provider telemetry, and machine paths. The runner accepts at most
256 KiB of input and 128 KiB of encoded state, with at most 256 entries.

OpenClaw still initializes machine configuration and credential migration
databases inside request-local scratch. The host discards these after each
process. Native conversation state crosses the process boundary only via the
checkpoint. Keep it private when publishing the user-visible message pair.

Run the loopback test with the installed launcher to verify native tool history
after all scratch directories have been emptied between subprocesses.

```sh
python3 examples/claw_adapters/openclaw_native/check.py /path/to/new-openclaw-native/openclaw-native
```

See the upstream [OpenClaw license](https://github.com/openclaw/openclaw/blob/v2026.12.7/LICENSE).
