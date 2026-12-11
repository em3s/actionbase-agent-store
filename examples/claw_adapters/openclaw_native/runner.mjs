import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { projectState, TOOLS, validateState } from "./snapshot.mjs";

const MAX_INPUT = 256 * 1024;
const dist = resolve(process.argv[2]);
const native = (file) => import(pathToFileURL(resolve(dist, file)));
const sessionKey = "agent:main:direct:actionbase-native";

async function readInput() {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of process.stdin) {
    bytes += chunk.length;
    if (bytes > MAX_INPUT) throw new Error("Input exceeds the runner limit");
    chunks.push(chunk);
  }
  const request = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (typeof request?.message !== "string" || !request.message.trim() ||
      Object.keys(request).sort().join(",") !== "message,prior") {
    throw new Error("Invalid native turn");
  }
  if (request.prior !== null) validateState(request.prior);
  return request;
}

function isLoopback(value) {
  try {
    const url = new URL(value);
    return url.protocol === "http:" && url.hostname === "127.0.0.1" &&
      !url.username && !url.password && !url.search && !url.hash;
  } catch {
    return false;
  }
}

async function verifyConfig() {
  const config = JSON.parse(await readFile(process.env.OPENCLAW_CONFIG_PATH, "utf8"));
  const allowed = config?.tools?.allow;
  const server = config?.mcp?.servers?.demo;
  const enabled = server?.toolFilter?.include;
  const providers = config?.models?.providers;
  if (config?.plugins?.enabled !== false || config?.tools?.toolSearch !== false ||
      config?.agents?.defaults?.contextInjection !== "never" ||
      Object.keys(providers || {}).join() !== "local" ||
      !isLoopback(providers.local.baseUrl) ||
      providers.local.api !== "openai-completions" ||
      providers.local.models?.map((model) => model.id).join() !== "demo-model" ||
      Object.keys(config?.mcp?.servers || {}).join() !== "demo" ||
      server?.enabled !== true || server?.transport !== "streamable-http" ||
      !isLoopback(server?.url) || !Array.isArray(enabled) || !Array.isArray(allowed) ||
      !enabled.length || new Set(enabled).size !== enabled.length || enabled.some((name) => !TOOLS.includes(name)) ||
      allowed.toSorted().join() !== enabled.map((name) => `demo__${name}`).sort().join()) {
    throw new Error("Native runner requires scoped loopback model and MCP");
  }
}

async function run() {
  const { message, prior } = await readInput();
  await verifyConfig();
  const { SessionManager } = await native("plugin-sdk/agent-sessions.js");
  const { runEmbeddedAgent } = await native("embedded-agent-D9pGhXk3.mjs");
  const { captureRuntimeConfigAsyncReader } = await native("io-Cjq5B12i.mjs");
  const { f: prepareAdmission } = await native("admitted-run-context-BfOHk0qC.mjs");
  const { t: createRecorder } = await native("user-turn-transcript-BbzV_HU-.mjs");
  const { t: GatewayScheduler } = await native("gateway-scheduler-CjLmNRbZ.mjs");
  const { u: setScheduler, r: disposeMcp } = await native("agent-bundle-mcp-manager-api-JOwUURaQ.mjs");

  const config = await captureRuntimeConfigAsyncReader()();
  const cwd = process.cwd();
  const manager = prior ? SessionManager.fromEntries(prior.entries, cwd) : SessionManager.inMemory(cwd);
  const sessionId = manager.getSessionId();
  const runId = randomUUID();
  const scheduler = new GatewayScheduler();
  await setScheduler(scheduler);
  let result;
  try {
    result = await runEmbeddedAgent({
      preparedRunAdmission: prepareAdmission(config, runId, "main", "system-agent.setup-inference"),
      userTurnTranscriptRecorder: createRecorder(message),
      sessionId, sessionKey, sessionPersistence: "detached", sessionManager: manager,
      agentId: "main", trigger: "manual", sessionFile: `in-memory:${sessionId}`,
      cwd, workspaceDir: cwd, agentDir: resolve(process.env.OPENCLAW_STATE_DIR, "agents/main/agent"),
      config, prompt: message, provider: "local", model: "demo-model", timeoutMs: 15000, runId,
      messageChannel: "openclaw", messageProvider: "openclaw",
      cleanupBundleMcpOnRunEnd: true, disableTrajectory: true, disableMessageTool: true,
      thinkLevel: "off", reasoningLevel: "off", verboseLevel: "off", codeModeOverride: false,
      preparedModelRuntimeMode: "isolated-read-only", authProfileStateMode: "read-only",
      allowAuthProfileFallback: false, retryConnectionErrors: false, retryTransientErrors: false,
    });
  } finally {
    await disposeMcp();
    await scheduler.stop();
  }
  const reply = result.payloads?.map((entry) => entry.text).filter(Boolean).join("");
  if (!reply?.trim() || manager.isPersisted()) throw new Error("OpenClaw did not complete a RAM turn");
  const state = projectState(manager.getHeader(), manager.getEntries());
  process.stdout.write(JSON.stringify({ reply, state }) + "\n");
}

run().catch(() => {
  console.error("OpenClaw could not complete the native checkpoint turn.");
  process.exitCode = 1;
});
