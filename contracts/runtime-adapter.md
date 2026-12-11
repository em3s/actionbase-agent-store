# Runtime adapter contract

Actionbase and PostgreSQL implement the same member state contract.
The demo host binds a repository to the authenticated member and calls
Claw through a runtime adapter. The runtime depends on the adapter's
behavior. The host supplies scoped context and operations and owns
storage credentials, request admission, and result publication.

```text
Actionbase ──┐
             ├─ MemberRepository ── Demo host ── Runtime adapter ── Claw
PostgreSQL ──┘
```

## Feature profiles

Declare the operations and guarantees a feature requires. This follows
Actionbase's storage design, which connects feature semantics to
operations such as point reads, bounded scans, deletion, and atomic
check-and-mutate. In the same way that immutable append and mutable edge
updates need different guarantees, runtime profiles select only the
operations their behavior requires. Completed turns form the baseline.
Workspace, memory, coordinated writers, and checkpoint behavior add their
own requirements when enabled. [Actionbase storage backends](https://kakao.github.io/actionbase/design/storage-backends/)

| Profile | Required semantics |
| --- | --- |
| Completed turns | Read a member's accepted head and bounded ordered window. Append once for a stable event identity. Deduplicate repeated writes of the same event. Recovering a completed receipt after a host restart requires the coordinated-writer profile. Treat acceptance and durable read visibility as separate milestones where the backend does. |
| Workspace documents | Read the file map and revision. Replace conditionally on the expected revision, preserving exact text and the distinction between absent and empty files. A stale write leaves the revision and files intact. |
| Admitted workspace | Replace the workspace conditionally on both the expected revision and a live turn owner. Record the managed effect with the mutation, so recovery can preserve it. |
| Native keyed memory | Recall, store, and remove a member-scoped entry with the ordering and key semantics expected by the adapter. Removing a keyed entry or a Hermes memory entry is distinct from deleting a workspace document. |
| Coordinated writers | Atomically claim and fence a member's attempt across writers. Renew by authority time, preserve request and event identity, and recover a completed receipt. A stale owner cannot publish or apply host-managed effects. |
| Completed native continuation | Store typed private runtime state with its completed display event. Load by exact identity and validate the pinned format. Public history and logs omit private execution state. |
| Mixed native continuation | Restore the selected runtime from its compatible typed checkpoint and pass completed display text across runtimes according to the host contract. Validate the selected history boundary before execution. |
| Recoverable managed tool boundary | Preserve a private frame for an admitted request. Resume only the supported boundary after exact ownership is reestablished. For a recoverable write, commit the workspace replacement, effect receipt, and tool frame as one guarded operation. An uncertain or unclassified effect retains the interrupted outcome. |

A shared-writer profile needs one atomic decision over the state it
checks and changes. A backend can use a database transaction or
check-and-set. An authority that serializes all conflicting writers can
also supply the semantics when it preserves the required atomicity,
durable publication, retry identity, and fencing across restart.
Evaluate Redis, SlateDB, and PostgreSQL against the selected profile
and deployment topology.

Hosts that offer first-only dispatch need an additional atomic absence
check on the scoped request key before granting ownership. A prior
admission keeps that key recorded after release or expiry. Once a turn
has completed, its exact receipt remains available through GET by request
ID and turn number.

Hosts that recover an interrupted dispatch may also inspect admission
through an opt-in exact receipt GET. An eligible cursor and a confirmed
absent request key permit a first-only claim. A recorded attempt requires
waiting for its receipt, and an unavailable or unconfirmed read remains
unknown. The claim must still check absence atomically with ownership.

Hosts may opt into ordinary request reconciliation after confirming
admission. It can finish publishing the exact staged event for that
request or mark an authoritatively expired or released request interrupted
when there is no recoverable tool checkpoint. The interruption preserves
committed effects and the accepted cursor. Reconciliation does not grant
ownership or invoke a model. Recoverable tool attempts keep their
checkpoint-specific recovery semantics.

For a configured in-flight recovery profile, an authority may regrant the
exact expired request only after verifying its private tool checkpoint. The
host validates the saved frame again under the new owner before continuing
with only the tools allowed at that boundary. A missing or invalid
checkpoint leaves the outcome unconfirmed without replaying the original
tool. The authority remains the source of recovery state across host
restarts.

Nanobot's optional read-then-write profile records two boundaries under the
same request. A saved read preserves its exact result and permits only the
uncommitted full-file write. The write, its effect receipt, and the second
checkpoint commit together. From that boundary, continuation receives both
saved results and runs with tools disabled.

## Adapter requirements

[`MemberRepository`](../examples/repository.py) covers head and bounded
turn reads, append, workspace read and replacement, and keyed memory.
Admission and native checkpoint support are separate host capabilities.
The host selects a backend once and keeps its repository scoped to one
member. The Actionbase graph explorer is backend-specific inspection.

[`RuntimeAdapter`](../examples/runtime_adapter.py) defines the completed
invocation boundary using `RuntimeTurn` and `RuntimeResult`. The host
binds the configured executable with `bind_completed_adapter`. Nanobot's
native checkpoint and recovery paths retain their specialized hooks.

The baseline adapter runs one bounded invocation with the configured
runtime and current input and returns its completed result or failure.
When an adapter uses a feature profile, it accepts the corresponding
context or scoped operations from the host. Native tools should receive
their normal argument and result shapes. The adapter keeps delivery
uncertainty visible to the host and private state out of public
observations. This contract describes the Python demo integration.

## Profile validation

The host selects `StorageProfile` requirements for enabled behavior.
`require_storage` rejects missing bound operations before use. This
checks that the repository exposes the required operations. Conformance
fixtures check their guarantees. Run `uv run --no-env-file contracts/runtime_adapter.py`
to check profile rejection and completed adapter invocation. A missing adapter or backend operation
makes that profile **unsupported**. An implementation
without evidence for a runtime, backend, version, or topology is
**unverified** there. Mark a profile **verified** only for the scope a
contract exercises.

Use the same deterministic input and native runtime across backends.
Compare results and scoped durable state after restart. Where the profile
permits concurrent writers or members, test overlapping requests, stale
owners, exact retry, and same request IDs used by different members.
Verify kernel file policy separately from member scoping and fresh
process startup. [Contract index](README.md) · [Runtime evidence and filesystem scope](../examples/runtime-capabilities.md)

The completed native contracts exercise each pinned runtime and format
individually. The nanobot managed-boundary contracts cover one read or
one whole-file replacement. The write contract checks that exact
recovery preserves the original workspace revision. External side
effects and arbitrary in-flight tool work are outside that coverage.
[Nanobot read recovery](README.md#one-recoverable-nanobot-read) · [Nanobot write recovery](README.md#one-recoverable-nanobot-write)
