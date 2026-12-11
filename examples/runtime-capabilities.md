# Runtime capability matrix

The demo starts a fresh runtime for each turn. Standard Actionbase turns
load recent conversation and the five saved workspace documents. The table
covers the demo's integrations. [Pinned versions](README.md#runtime-setup)

| Runtime | Recent turns after restart and in a shared process | Workspace documents from Actionbase | Native long-lived memory | Runtime state across turns |
| --- | --- | --- | --- | --- |
| nanobot | Verified | Verified | Verified for reading and patching an existing `USER.md`, creating it for a second member, and cold read-back. `memory/MEMORY.md` is writable through the same adapter. A pinned tool probe removed one note via a blank `apply_patch` replacement, advanced the workspace revision, and read the retained entries with a fresh tool. It rejected whole-document deletion. Database restart coverage is pending for removal. | Default turns load recent history into memory. The optional native mode restores completed session messages and tool context. Separate opt-in modes on Actionbase and PostgreSQL can resume a single managed read or whole-file replacement after it commits. A same-ID write retry returns the original workspace revision. [Read recovery](../contracts/README.md#one-recoverable-nanobot-read) · [Write recovery](../contracts/README.md#one-recoverable-nanobot-write) |
| OpenClaw | Verified | Verified | The pinned runtime verifies native writes and edits to `USER.md` and `MEMORY.md` and bounded `memory_get` cold reads on Redis and SlateDB. Cold reads were also verified for both members in standalone and shared-process browser demos. Indexed search, daily notes, and removal are outside this coverage. | Default turns load recent transcript. The optional fixed OpenClaw 2026.12.7 mode restores the completed read-only conversation statistics tool result from a private checkpoint on both backends. [Native checkpoint contract](../contracts/README.md#native-openclaw-checkpoints) |
| ZeroClaw | Verified | Verified | Direct Redis and SlateDB tests verify keyed store, overwrite, forget, and cold recall. Browser parity verifies keyed store and cold recall for both members in standalone and shared processes. Entries live in `memory_entries`. The adapter supports one action per turn, with literal matching and recency ordering. | Default turns load the recent transcript. The pinned 0.9.0 single-shot mode preserves exact browser text and restores a completed read-only statistics result from its private v2 session on both backends. The standard adapter handles keyed memory. [Native checkpoint contract](../contracts/README.md#native-zeroclaw-checkpoints) |
| PicoClaw | Verified | Verified | Direct Redis and SlateDB tests verify reading, writing, editing, and appending `USER.md` and `memory/MEMORY.md`. Browser parity verifies native writes and cold reads for both members in standalone and shared processes. The adapter supports one action per turn. Dated notes are outside this memory coverage. | Default turns load recent transcript. The pinned native runner can restore a completed session summary and retained messages. |
| Hermes Agent | Verified | Verified | A dedicated Redis and SlateDB contract verifies native add, patch, remove, and restart persistence. Standalone and shared-process browser parity verifies add and cold recall for both members. | Default turns load recent history. The optional fixed Hermes Agent v1.0.0 mode restores a completed read-only conversation statistics tool result from a private checkpoint on both backends. [Native checkpoint contract](../contracts/README.md#native-hermes-agent-checkpoints) |
| NanoClaw | Verified | Verified | Cold Actionbase workspace reads are verified. A stock-compatible, fileless adapter for native group memory remains unavailable. | A fresh container uses a temporary SQLite mailbox. Recovery covers completed turns and workspace. |
| Browser Use | Partial. Two fixed catalog stages over a demo restart. | Absent in the catalog sample. | Absent in the catalog sample. | A fresh Chrome profile restores the selected item from a bounded completed checkpoint. [Browser Use contract](../contracts/README.md#browser-use-on-actionbase-and-postgresql) |

**Verified** means the browser contracts checked the behavior with a
deterministic model and the named runtime. The shared-process case runs two
members in one demo process. Each member has separate saved history and
workspace data.

The optional native mode can switch nanobot and PicoClaw within one member
on Actionbase and PostgreSQL. Each runtime restores its own native state.
Only completed user and assistant text crosses runtimes. In-flight recovery
and provider-managed continuation IDs are outside these checks.
[Mixed-runtime browser contract](../contracts/mixed_native_browser.py)

The demo's **Capabilities** tab uses **O** for verified behavior, **△**
for partial support or verification, and **X** for capabilities absent
from the demo integration. Each cell identifies its scope.

The Workspace panel can edit the five managed documents for every runtime.
The native-memory column tracks writes made by the runtime itself.
[nanobot filesystem tools](https://github.com/HKUDS/nanobot/blob/v0.5.0/nanobot/agent/tools/filesystem.py)
· [Hermes memory tool](https://github.com/NousResearch/hermes-agent/blob/v1.0.0/tools/memory_tool.py)
· [OpenClaw memory documentation](https://docs.openclaw.ai/concepts/memory)

## Filesystem isolation evidence

The [macOS Seatbelt contract](../contracts/strict_workspace.py) verifies
kernel denials for prior application state, symlink reads, installed asset
writes, host service sockets, and named profile and session files in
temporary scratch. Ordinary scratch stays writable. Strict nanobot
execution also passed the kernel checks. The launcher and the NanoClaw
container provide partial evidence for the other runtime configurations.
See [Check local state isolation on macOS](README.md#check-local-state-isolation-on-macos).

## Updating this matrix

Run the [standalone and shared-process browser contracts](../contracts/README.md#single-and-shared-demo-processes)
with the matching runtime versions. For a native-memory change, exercise
save, edit, and removal separately. Check the tool result, the corresponding
Actionbase row and revision, and a fresh runtime read after restart with an
empty recent-turn cache. Include a second member to detect cross-member
changes. Update only the capabilities those checks demonstrate and link
to the relevant contract. For a filesystem guarantee, run the kernel
probe in the claimed runtime environment.
