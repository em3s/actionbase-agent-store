# Runtime capability matrix

**O** verified for the stated scenario · **△** optional, restricted, or partly verified · **X** absent in the current integration · **?** available or plausible, with no matching verification here. Versions are pinned in the [runtime setup](README.md#runtime-setup). Shared checks use two separate member histories and workspaces in one process. Cold Actionbase checks use durable state after the recent-turn cache is empty.

## History, workspace, and memory

This table reports Actionbase browser parity. The memory column tracks operations performed by the native runtime, in the order create / edit / remove / cold recall. All five managed workspace documents can also be edited in the browser panel. The dedicated runtime memory tests linked below use Redis and SlateDB. The PostgreSQL completed-session checks in the next table cover a different capability.

| Runtime | Shared + cold history | Workspace profile | Native memory create / edit / remove / recall | Tested memory scope |
| --- | --- | --- | --- | --- |
| nanobot 0.5.0 | O | O | O / O / △ / O | Native `USER.md` create, patch, and cold read-back. `memory/MEMORY.md` is writable through the same adapter. A pinned tool probe removed one note via a blank patch and read back retained entries. Whole-document deletion is rejected. Cold database removal remains unverified. |
| OpenClaw 2026.12.7 | O | O | O / O / ? / O | `USER.md` and `MEMORY.md` writes and edits, with bounded cold `memory_get`. Indexed search and daily notes are outside the check. [Memory contract](../contracts/openclaw_memory.py) |
| ZeroClaw 0.9.0 | O | O | O / O / O / O | Standard adapter uses `memory_entries` for keyed store, overwrite, forget, and cold recall. One action per turn with literal matching and recency ordering. [Memory contract](../contracts/zeroclaw_memory.py) |
| PicoClaw 0.3.1 | O | O | O / O / ? / O | Native read, write, edit, and append of `USER.md` and `memory/MEMORY.md`. One action per turn. Dated notes are outside the check. [Memory contract](../contracts/picoclaw_memory.py) |
| Hermes Agent 1.0.0 | O | O | O / O / O / O | Native add, patch, remove, and restart persistence. Standalone and shared browser checks cover add and cold recall. [Memory contract](../contracts/hermes_memory.py) |
| NanoClaw 2026.11.0 (legacy) | O | O | X / X / X / X | Previously verified cold workspace reads. A stock-compatible fileless group-memory adapter is absent. [Browser parity contract](../contracts/README.md#single-and-shared-demo-processes) |

## Native continuation and service execution

A completed checkpoint preserves runtime-specific state, such as an exact tool call and result, in its private sidecar. The default chat path restores recent conversation text. Actionbase uses Redis, Kafka, and durable SlateDB for the integrated service checks. PostgreSQL is independently selectable and runs the same host-side contract without those services.

| Runtime | Completed native state on Actionbase | Completed native state on PostgreSQL | Recoverable in-flight on both | Service API final result on both | Service live progress | Strict filesystem |
| --- | --- | --- | --- | --- | --- | --- |
| nanobot 0.5.0 | △ Completed messages and tool context | △ Same fixed native scope and mixed-runtime branch | △ One managed read or one whole-file replacement | ? | X | O Verified nanobot path on macOS |
| OpenClaw 2026.12.7 | △ Fixed native stats tool result | △ Same fixed native stats check | X | ? | X | △ Scoped launcher evidence |
| ZeroClaw 0.9.0 | △ Patched single-shot v2 session and stats tool result | △ Same fixed native stats check | X | △ Real fixed runner, standalone/shared and exact recovery after disconnect | △ Opt-in native text and stats notification | △ Scoped single-shot scratch evidence |
| PicoClaw 0.3.1 | △ Direct completed native messages, tool context, and summary | △ Mixed-runtime tool-context check | X | ? | X | △ Direct pinned macOS runner denies local writes and session reads with host-prepared config |
| Hermes Agent 1.0.0 | △ Fixed native stats tool result | △ Same fixed native stats check | X | ? | X | △ Scoped launcher evidence |
| NanoClaw 2026.11.0 (legacy) | X | X | X | X | X | △ Read-only container and temporary SQLite mailbox on scratch |

- **nanobot.** The in-flight read/write modes are separate opt-ins. Repeating a completed write with the same request ID returns the original workspace revision. [Completed sessions](../contracts/README.md#completed-nanobot-sessions) · [Read recovery](../contracts/README.md#one-recoverable-nanobot-read) · [Write recovery](../contracts/README.md#one-recoverable-nanobot-write)
- **OpenClaw, ZeroClaw, and Hermes Agent.** The completed checks use a read-only conversation statistics tool. ZeroClaw’s separate keyed-memory adapter is covered in the first table. [OpenClaw](../contracts/README.md#native-openclaw-checkpoints) · [ZeroClaw](../contracts/README.md#native-zeroclaw-checkpoints) · [Hermes Agent](../contracts/README.md#native-hermes-agent-checkpoints)
- **ZeroClaw keyed memory.** The standard adapter covers keyed CRUD. The opt-in pinned native mode adds read-only `agent_store__memory_get` for one exact key and can continue an existing statistics session. Deleting the current key leaves prior tool results in the native checkpoint. [Keyed memory setup](README.md#manage-an-agents-keyed-memory)
- **ZeroClaw Calendar.** The opt-in read-only callback restores the exact completed native result after restart on Actionbase and PostgreSQL. The timed proposal tool restores its typed approval receipt on both stores. The app performs the Calendar change after user approval. [Read contract](../contracts/calendar_callback.py) · [Proposal contract](../contracts/calendar_proposal.py)
- **PicoClaw.** The mixed nanobot → PicoClaw → nanobot check keeps each runtime’s native state private and shares only completed user and assistant text. The direct PicoClaw contract covers compaction and summary. [Direct sessions](../contracts/README.md#completed-picoclaw-sessions) · [Mixed-runtime browser contract](../contracts/mixed_native_browser.py)
- **NanoClaw.** The demo restores completed conversation history and workspace documents from Actionbase. A separate Claude Agent SDK prototype restored completed native sessions in fresh containers on Redis and SlateDB/MinIO, including after an Actionbase restart. Native checkpoint support in the NanoClaw adapter remains unverified.
- **Service API.** The current profile exposes authenticated execution and exact receipt lookup. A successful final response requires the accepted turn and private checkpoint. The opt-in ZeroClaw path streams live-provider text and one allowlisted stats result notification. Shared Chrome observed eligible preview before the provider released the final response and replayed an app-owned terminal event with `Last-Event-ID`. Exact receipt lookup after a service disconnect passed on Actionbase and PostgreSQL. The scoped `/stop` endpoint durably fences the admitted attempt and preserves committed managed changes on both backends. Provider termination, product Stop controls, and service progress replay remain outside these checks. [Stop semantics](README.md#stop-an-admitted-turn) · [Service setup and receipt semantics](README.md#serve-completed-turns-to-another-service) · [Transport contract](../contracts/agent_progress.py) · [Pinned runner](claw_adapters/zeroclaw_native/README.md)
- **Filesystem.** The macOS nanobot contract checks kernel denial of prior application-state reads and writes, symlink reads, installed asset writes, host service sockets, and named profile/session files in scratch. Ordinary scratch stays writable. Each other row is limited to the isolation checked for that configuration. [Seatbelt contract](../contracts/strict_workspace.py) · [Launch instructions](README.md#check-local-state-isolation-on-macos)

## Storage behavior profiles

`CONVERSATION` covers ordered recent turns and append. `WORKSPACE` covers managed profile documents, and `KEYED_MEMORY` covers scoped entries. `NATIVE_SESSION` covers fixed-runtime completed checkpoints, with `MIXED_NATIVE_SESSION` requiring its own restore operation. `TURN_ADMISSION` and the admitted workspace and memory profiles require the matching coordinated operations. `RECOVERABLE_READ` and `RECOVERABLE_WRITE` require the corresponding in-flight checkpoint mode. Profiles describe operations the integration needs and are checked at the storage binding. [Profile contract](../contracts/runtime-adapter.md)

## Browser Use catalog sample

Browser Use 1.0.12 with Playwright 1.65.2 verifies two fixed read-only catalog stages over restart with a fresh Chrome profile. The bounded completed checkpoint retains the selected item on Actionbase and PostgreSQL (△). Managed workspace, native memory editing, and in-flight recovery are absent from this sample (X). [Browser Use contract](../contracts/README.md#browser-use-on-actionbase-and-postgresql)
