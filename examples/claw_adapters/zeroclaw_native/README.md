# ZeroClaw native checkpoint runner

This bundle builds the ZeroClaw 0.9.0 CLI at commit
[`6c78ba59bce6a3d5079cf0c0310488770e264ad4`](https://github.com/zeroclaw-labs/zeroclaw/tree/6c78ba59bce6a3d5079cf0c0310488770e264ad4)
with a [checkpoint patch](session.patch) and an opt-in [progress patch](progress.patch).
The checkpoint patch uses ZeroClaw's own
v2 session loader and serializer for completed single-shot turns. It
retains verbatim input with line breaks, leading slashes, and whitespace.

Install Rust 1.96.0 through rustup and use Python 3.12 or newer for
archive verification and the local check. The build checks the source
archive digest, applies the patch, and builds with the pinned Cargo lockfile.

```sh
rustup toolchain install 1.96.0 --profile minimal
examples/claw_adapters/zeroclaw_native/build.sh /tmp/zeroclaw-native
python3 examples/claw_adapters/zeroclaw_native/check.py /tmp/zeroclaw-native
python3 examples/claw_adapters/zeroclaw_native/check.py /tmp/zeroclaw-native --live
```

The host invokes the binary with an isolated configuration and session file.

```sh
zeroclaw-native --config-dir "$config_dir" agent --agent demo \
    --session-state-file "$session_file" "--message=$message"
```

The file uses ZeroClaw's native v2 JSON format, including its ordered
history, tool carriers, and trim-breadcrumb flag. Use fresh private
scratch space, validate the session file in the host, and remove the
runtime-generated system prompt before saving portable state. The demo
configures a loopback model, the read-only `conversation_stats` MCP tool,
disabled native memory, and nonpersistent channel sessions.

The local check runs two processes with separate scratch directories and
verifies exact multiline input and restoration of the prior tool frames.
The tool executes once. A rejected third turn leaves the previous
snapshot bytes intact. The check uses a synthetic loopback model and
requires no provider credential.

The host enables progress by supplying a callback to
`run_snapshot_turn(..., progress=callback)`. The runner exports guarded
native text deltas and correlated start and finish events for the read-only
stats tool to a bounded JSONL file beside the private checkpoint. Progress
contains no tool arguments or results. Events are provisional. The host
still verifies the completed checkpoint before returning the turn.

The `--live` check holds back the synthetic model's final SSE frame until
the caller sees the first native delta. It confirms that the runner is still
active and that the prior checkpoint is unchanged while the response is held.
