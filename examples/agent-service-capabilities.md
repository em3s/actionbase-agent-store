# Agent service capability comparison

Actionbase Agent Store is a prototype. Its service API exposes scoped
execution and exact final results. This comparison records the prototype's
tested behavior and the alternatives' documented behavior as of December 11,
2026. Production readiness and performance are outside the comparison.

**O** means the named behavior was observed in the prototype or documented
by the vendor. **△** means scope-limited, experimental, or supplied by one
part of a larger integration. **X** means the package explicitly leaves
the feature out of scope. **?** means the reviewed documentation does not
establish the behavior. Vendor documentation is not independent test evidence.

| Capability | Actionbase Agent Store prototype | OpenClaw Gateway | AWS AgentCore Runtime + Memory | Cloudflare Agents | LangSmith Agent Server |
| --- | --- | --- | --- | --- | --- |
| App-owned identity and service authorization | O · App authenticates users. Separate service bearers bind requests to configured member scopes. | △ · Gateway authentication and operator scopes. The Gateway defines the trust boundary. | △ · JWT or SigV4 session identity. The app maintains user-to-session mapping. | △ · App authorization at the Worker/object boundary in the documented design. | O · Custom auth and owner-based resource filters. |
| User or session isolation | O · Two members had distinct state and credentials in shared and standalone layouts. | △ · Separate agent state and sessions within one trusted Gateway. Separate Gateways for untrusted users. | O · Per-session microVM compute, memory, and filesystem. Supported requests can pin session ownership. | △ · Durable Object isolation with app-defined identity and routing. | △ · Owner filters and per-thread state. |
| Multiple independently scoped agents for one owner | △ · One owner can have configured agents with separate conversations, workspace, memory, and native state. One conversation per agent. [Contract](../contracts/owner_agents.py) | O · Multiple agents with separate workspace and session state in one Gateway. | △ · An application can assign multiple sessions and runtimes. | △ · Per-user design can use separate objects for conversations and other resources. | △ · Multiple assistants and threads. Ownership and access rules are configured by the app. |
| Run identity and exact result recovery | O · Stable request and turn identity, exact retry and final result lookup. | △ · Durable submission deduplication and run ID. The receipt confirms acceptance. | △ · Runtime session identity and app-managed outcome policy. | △ · Experimental HarnessStore keeps requests, runs, messages, and events for an external loop. | △ · Runs are addressable and have durable workflow state. |
| Live progress | △ · Opt-in pinned ZeroClaw streams provider text and an allowlisted stats result notification. | O · Live Gateway WebSocket chat and agent events. | O · Invocation output streams over SSE or WebSocket. | △ · Experimental Streams emits output as it arrives. | O · Token and state streaming. |
| Reconnect replay | △ · Exact final receipt after disconnect on Actionbase and PostgreSQL. An opt-in app replayed its terminal SSE event in Chrome with `Last-Event-ID`. Service progress replay is outside the API. | △ · Reconnect reconciles the saved transcript and retries with the original submission key. | ? · Ordered replay of interrupted invocation output is unverified here. | △ · Experimental Streams supports reconnecting to saved output. | O · Thread streaming resumes with `Last-Event-ID`. |
| Stop | △ · Durable Stop fences the exact admitted attempt on Actionbase and PostgreSQL. Committed changes remain. Provider termination and a product Stop control are outside the tested scope. [Stop contract](../contracts/service_stop.py) | O · `chat.abort` can target an exact run. | △ · `StopRuntimeSession` stops a runtime session. | △ · The Think harness documents request cancellation. An external loop integrates its own Stop. | O · Agent Server sends run cancellation to the worker. |
| Cold recovery of native Claw tool state | O · Pinned native profiles restore exact completed tool context; the scope varies by runtime. | △ · The Gateway retains provider replay data in its native transcript and defines the external harness boundary. | △ · The experimental OpenClaw sample restores native state files via session storage and S3. | ? · An external harness can store its own state. Exact cold recovery for a pinned Claw is unverified here. | △ · Graph checkpoints persist workflow state. A wrapped runtime owns its native state mapping. |
| Common contract across independent state stores | O · Actionbase and PostgreSQL implementations passed the tested profiles. Cross-store migration is outside the prototype. | △ · SQLite and PostgreSQL cover supported Gateway state families. | △ · Managed memory and persistent filesystem options. The application chooses its own external state integration. | ? · The documented HarnessStore uses Durable Object SQLite. An interchangeable store is unverified here. | △ · PostgreSQL defaults, MongoDB checkpoint storage, and an alpha custom checkpointer. PostgreSQL remains required for other server resources. |
| Downstream delivery and replay | △ · Kafka relay and durable history replay are tested behind the Actionbase adapter. The service API exposes exact results. | ? · No comparable downstream replay contract established by the sources below. | △ · Memory events are retained by actor/session and can feed long-term extraction. | △ · An external harness can persist events for its clients. | △ · Run webhooks and resumable thread streams cover different delivery surfaces. |

## Sources and scope

- **Actionbase Agent Store.** The service listener is a loopback integration
  boundary. It accepts a scoped request and retrieves an exact final
  result. The browser acceptance exercised two members, restarted workers,
  restored native tool context, and checked exact replay. In shared Chrome,
  the app showed eligible native text while the provider held the final
  response. The service transport contract checks frame limits and
  disconnect behavior.
  [Service API](README.md#serve-completed-turns-to-another-service) ·
  [Transport contract](../contracts/agent_progress.py) ·
  [Pinned runner](claw_adapters/zeroclaw_native/README.md) ·
  [Runtime capabilities](runtime-capabilities.md) ·
  [Relay contract](../contracts/README.md#kafka-relay)
- **OpenClaw.** The Gateway documents supported PostgreSQL state,
  application integration through external harness plugins, separately
  scoped agents, and chat submission and abort behavior. Its trust
  model describes when to deploy separate Gateways.
  [PostgreSQL](https://docs.openclaw.ai/gateway/postgresql) ·
  [Trust model](https://docs.openclaw.ai/gateway/security/trust-model) ·
  [External harness](https://docs.openclaw.ai/plugins/sdk-agent-harness/core-ownership) ·
  [Agents](https://docs.openclaw.ai/concepts/multi-agent/index.html) ·
  [Chat and abort](https://docs.openclaw.ai/gateway/protocol/rpc-session-control) ·
  [Transport](https://docs.openclaw.ai/gateway/protocol/transport)
- **AWS.** A container implements the Runtime service protocol.
  The experimental OpenClaw example runs per-user containers and mirrors
  local native SQLite and workspace files. Memory is a separate service.
  [Runtime HTTP protocol](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-http-protocol-contract.html) ·
  [StopRuntimeSession](https://docs.aws.amazon.com/bedrock-agentcore/latest/APIReference/API_StopRuntimeSession.html) ·
  [Session identity and isolation](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-sessions.html) ·
  [Memory events](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/memory-get-started.html) ·
  [Filesystem options](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-filesystem-configurations.html) ·
  [OpenClaw sample](https://github.com/aws-samples/sample-host-openclaw-on-amazon-bedrock-agentcore)
- **Cloudflare.** The experimental HarnessStore records state for an agent
  loop running elsewhere. The separate Sessions, Streams, and Tasks
  APIs compose a loop, its run control, and replayable output.
  [Think run cancellation](https://developers.cloudflare.com/agents/harnesses/think/sub-agents/#cancel-a-turn) ·
  [External loop and streams](https://developers.cloudflare.com/agents/harnesses/build-your-own/) ·
  [Per-user authorization and object scoping](https://developers.cloudflare.com/durable-objects/best-practices/architecture-examples/)
- **LangSmith.** External frameworks can be wrapped as workflows. The
  custom checkpointer validates required and optional operations and
  provides a conformance suite.
  [External frameworks](https://docs.langchain.com/langsmith/deploy-other-frameworks) ·
  [Authentication](https://docs.langchain.com/langsmith/custom-auth) ·
  [Assistants](https://docs.langchain.com/langsmith/configuration-cloud) ·
  [Streaming](https://docs.langchain.com/langsmith/streaming) ·
  [Agent Server](https://docs.langchain.com/langsmith/agent-server) ·
  [Checkpointer](https://docs.langchain.com/langsmith/custom-checkpointer) ·
  [Data plane and cancellation](https://docs.langchain.com/langsmith/data-plane#communication)

**Direct PostgreSQL plus application code** is also a baseline. PostgreSQL
supplies transactions, row-level security policies, and logical decoding.
The application defines agent scopes, exact run receipts, native checkpoint
formats, and the client event and Stop protocol. Compare a concrete
implementation of those behaviors through the same acceptance tests.
[Transactions](https://www.postgresql.org/docs/current/tutorial-transactions.html) ·
[Row security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html) ·
[Logical decoding](https://www.postgresql.org/docs/current/logicaldecoding.html)
