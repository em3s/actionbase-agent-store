# Actionbase Agent Store agent instructions

AI coding agents implement and verify changes in this repository. Use the
[agent harness](.agents/README.md) for the shared verification workflow.

## Implementation

- Deliver one capability at a time. For v3 changes, establish the public
  HTTP contract against the pinned upstream commit in
  [contracts/README.md](contracts/README.md). Record status codes, response
  shapes, ordering, and relevant failure cases.
- Implement the capability in `agent-store-server`. Keep legacy v1/v2 and HBase
  implementations out of the runtime. Preserve supported behavior on both
  Redis and SlateDB, including restart and replay behavior where applicable.
- Extend an existing contract when possible. Keep fixtures isolated and
  document any intentional difference from upstream.
- When authorized, publish verified commits directly to this repository's
  `main`. Do not open pull requests for this workflow. Verify the destination
  before every push. Treat `kakao/actionbase` as read-only and never push to
  upstream or rewrite remote history.
- Use disposable services for verification and clean up only resources
  created by the current task. Keep credentials out of tracked files and logs.
