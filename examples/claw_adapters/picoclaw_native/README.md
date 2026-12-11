# PicoClaw native session runner

Build with Go 1.25.11 and put the executable in an existing output directory.

```sh
examples/claw_adapters/picoclaw_native/build.sh /path/to/picoclaw-native
```

The build downloads and verifies the official PicoClaw v0.3.1 source, applies
`session.patch` in a temporary directory, and compiles the one-turn launcher.
The patch injects PicoClaw's in-memory session store before JSONL initialization.
It runs native post-turn summarization inline so the exported summary and
retained messages belong to the same completed turn.

The runner takes no command-line arguments. Set `PICOCLAW_CONFIG` to the
trusted, request-local PicoClaw config file. Send one UTF-8 JSON object on
stdin with `message` and `prior` (null or the previous result's `state`).
A successful runner writes one JSON line with `reply` and `state`. The state
consists of `format` (always `picoclaw-0.3.1-snapshot-v1`), `messages` in
PicoClaw's native JSON format, and `summary`. It supports a single direct text
session using the default legacy context manager. The host owns durable storage.

Both input and output are limited to 256 KiB. The encoded snapshot is limited
to 128 KiB. Native execution has a 15-second deadline, with up to three seconds of the
remaining budget available for inline summarization. If that summary deadline
expires, the runner exports the completed turn and the uncompressed state.
Failures exit nonzero with a diagnostic that contains no session contents.

PicoClaw is distributed under its upstream [license](https://github.com/sipeed/picoclaw/blob/v0.3.1/LICENSE).
