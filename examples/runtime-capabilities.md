# Runtime capability matrix

The demo recreates the runtime for each turn. Actionbase supplies the recent
completed turns and the five saved workspace documents. The scope below is
the integration in this repository. See [Runtime setup](README.md#runtime-setup)
for pinned versions.

| Runtime | Recent turns after restart and in a shared process | Workspace documents from Actionbase | Native long-lived memory | Runtime state across turns |
| --- | --- | --- | --- | --- |
| nanobot | Verified | Verified | Verified for reading and patching an existing `USER.md`, creating it for a second member, and cold read-back. `memory/MEMORY.md` is writable through the same adapter. Removal is unverified. | A fresh in-memory session receives the restored history. The demo creates no local session database. |
| OpenClaw | Verified | Verified | The pinned runtime verifies native writes and edits to `USER.md` and `MEMORY.md` and bounded `memory_get` cold reads on Redis and SlateDB. Cold reads were also verified for both members in standalone and shared-process browser demos. Indexed search, daily notes, and removal are outside this coverage. | A fresh CLI turn receives the restored transcript. Native session continuation is unverified. |
| ZeroClaw | Verified | Verified | Direct Redis and SlateDB tests verify keyed store, overwrite, forget, and cold recall. Browser parity verifies keyed store and cold recall for both members in standalone and shared processes. Entries live in `memory_entries`. The adapter supports one action per turn, with literal matching and recency ordering. | A fresh CLI turn receives the restored transcript. Native session continuation is unverified. |
| PicoClaw | Verified | Verified | Direct Redis and SlateDB tests verify reading, writing, editing, and appending `USER.md` and `memory/MEMORY.md`. Browser parity verifies native writes and cold reads for both members in standalone and shared processes. The adapter supports one action per turn. Dated notes and native session state are outside this coverage. | Transcript-only conversation rehydration in a fresh CLI home and workspace. |
| Hermes Agent | Verified | Verified | A dedicated Redis and SlateDB contract verifies native add, patch, remove, and restart persistence. Standalone and shared-process browser parity verifies add and cold recall for both members. | A fresh runtime receives the restored history. Provider-native session continuation is unverified. |
| NanoClaw | Verified | Verified | Cold Actionbase workspace reads are verified. A stock-compatible, fileless adapter for native group memory remains unavailable. | A fresh container uses a temporary SQLite mailbox. Recovery covers completed turns and workspace. |

**Verified** means the browser contracts checked the behavior with a
deterministic model and the named runtime. The shared-process case runs two
members in one demo process. Each member has separate saved history and
workspace data. A cross-turn recovery contract for provider-native
continuation IDs, in-flight checkpoints, and tool execution state is
pending. Verify the Actionbase row before claiming that a write is durable.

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
