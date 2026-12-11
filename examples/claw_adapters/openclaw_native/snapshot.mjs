export const FORMAT = "openclaw-2026.12.7-snapshot-v1";
const LIMIT = 128 * 1024;
const MAX_ENTRIES = 256;
const ENTRY_FIELDS = ["type", "id", "parentId", "timestamp"];
const USAGE = ["input", "output", "cacheRead", "cacheWrite", "totalTokens"];
const COST = ["input", "output", "cacheRead", "cacheWrite", "total"];
export const TOOLS = ["conversation_stats", "memory_get", "write", "edit"];

function pick(row, keys) {
  return Object.fromEntries(keys.map((key) => [key, row[key]]));
}

function valid(condition) {
  if (!condition) throw new Error("Unsupported OpenClaw checkpoint");
}

function isRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function text(value) {
  return typeof value === "string";
}

function number(value) {
  return Number.isFinite(value) && value >= 0;
}

function identity(value) {
  return text(value) && /^[a-zA-Z0-9_:-]{1,128}$/.test(value);
}

function uuid(value) {
  return text(value) && /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(value);
}

function time(value) {
  return text(value) && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value) &&
    Number.isFinite(Date.parse(value));
}

function validTool(name, args) {
  if (!isRecord(args)) return false;
  const keys = Object.keys(args).sort().join(",");
  const positive = (value) => Number.isSafeInteger(value) && value >= 1;
  if (name === "demo__conversation_stats") {
    return keys === "" || (keys === "last_n" && positive(args.last_n) && args.last_n <= 20);
  }
  if (!["MEMORY.md", "USER.md"].includes(args.path)) return false;
  switch (name) {
    case "demo__memory_get":
      return Object.keys(args).every((key) => ["path", "from", "lines", "corpus"].includes(key)) &&
        (!Object.hasOwn(args, "from") || positive(args.from)) &&
        (!Object.hasOwn(args, "lines") || positive(args.lines)) &&
        (!Object.hasOwn(args, "corpus") || args.corpus === "memory");
    case "demo__write":
      return keys === "content,path" && text(args.content);
    case "demo__edit":
      return keys === "edits,path" && Array.isArray(args.edits) && args.edits.length > 0 &&
        args.edits.every((edit) => isRecord(edit) && Object.keys(edit).sort().join(",") === "newText,oldText" &&
          text(edit.oldText) && text(edit.newText));
    default:
      return false;
  }
}

function messageProjection(row, pending) {
  valid(isRecord(row) && Number.isSafeInteger(row.timestamp) && row.timestamp >= 0);
  if (row.role === "user") {
    valid(!pending.size && text(row.content));
    return pick(row, ["role", "content", "timestamp"]);
  }
  valid(Array.isArray(row.content) && (row.role !== "assistant" || !pending.size));
  const content = row.content.map((block) => {
    if (block?.type === "text" && text(block.text)) return pick(block, ["type", "text"]);
    valid(row.role === "assistant" && block?.type === "toolCall" && identity(block.id) &&
      validTool(block.name, block.arguments) && !pending.has(block.id));
    pending.set(block.id, block.name);
    return pick(block, ["type", "id", "name", "arguments"]);
  });
  if (row.role === "assistant") {
    valid(row.api === "openai-completions" && row.provider === "local" && row.model === "demo-model" &&
      ["stop", "toolUse", "length"].includes(row.stopReason) && (row.stopReason === "toolUse") === (pending.size > 0) &&
      isRecord(row.usage) && isRecord(row.usage.cost) &&
      USAGE.every((key) => Number.isSafeInteger(row.usage[key]) && number(row.usage[key])) && COST.every((key) => number(row.usage.cost[key])));
    const usage = { ...pick(row.usage, USAGE), cost: pick(row.usage.cost, COST) };
    return { ...pick(row, ["role", "api", "provider", "model", "stopReason", "timestamp"]), content, usage };
  }
  valid(row.role === "toolResult" && identity(row.toolCallId) && pending.get(row.toolCallId) === row.toolName &&
    typeof row.isError === "boolean");
  pending.delete(row.toolCallId);
  return { ...pick(row, ["role", "toolCallId", "toolName", "isError", "timestamp"]), content };
}

export function projectState(header, rows) {
  valid(header?.type === "session" && header.version === 4 && uuid(header.id) && time(header.timestamp));
  valid(Array.isArray(rows) && rows.length < MAX_ENTRIES * 4);
  const entries = [{ ...pick(header, ["type", "version", "id", "timestamp"]), cwd: "/workspace" }];
  const pending = new Map();
  const ids = new Set();
  let parentId = null;
  let sourceParentId = null;
  let completed = false;
  for (const row of rows) {
    valid(uuid(row.id) && !ids.has(row.id) && time(row.timestamp) && row.parentId === sourceParentId &&
      row.appendMode === undefined);
    sourceParentId = row.id;
    if (["custom", "custom_message"].includes(row.type)) continue;
    const base = { ...pick(row, ENTRY_FIELDS), parentId };
    let entry;
    switch (row.type) {
      case "model_change":
        valid(row.provider === "local" && row.modelId === "demo-model");
        entry = { ...base, ...pick(row, ["provider", "modelId"]) };
        break;
      case "thinking_level_change":
        valid(row.thinkingLevel === "off");
        entry = { ...base, thinkingLevel: row.thinkingLevel };
        break;
      case "message":
        entry = { ...base, message: messageProjection(row.message, pending) };
        completed = entry.message.role === "assistant" && entry.message.stopReason !== "toolUse" &&
          entry.message.content.some((block) => block.type === "text" && block.text.trim());
        break;
      case "compaction":
        valid(text(row.summary) && ids.has(row.firstKeptEntryId) && Number.isSafeInteger(row.tokensBefore) &&
          row.tokensBefore >= 0 && !pending.size);
        entry = { ...base, ...pick(row, ["summary", "firstKeptEntryId", "tokensBefore"]) };
        break;
      default:
        throw new Error("Unsupported OpenClaw entry");
    }
    ids.add(row.id);
    entries.push(entry);
    parentId = row.id;
  }
  const state = { format: FORMAT, entries };
  valid(completed && !pending.size && entries.length <= MAX_ENTRIES && Buffer.byteLength(JSON.stringify(state)) <= LIMIT);
  return state;
}

function equalShape(value, projected) {
  if (Array.isArray(projected)) return Array.isArray(value) && value.length === projected.length &&
    projected.every((item, index) => equalShape(value[index], item));
  if (isRecord(projected)) return isRecord(value) && Object.keys(value).length === Object.keys(projected).length &&
    Object.keys(projected).every((key) => Object.hasOwn(value, key) && equalShape(value[key], projected[key]));
  return value === projected;
}

export function validateState(state) {
  valid(isRecord(state) && state.format === FORMAT && Array.isArray(state.entries) && state.entries.length <= MAX_ENTRIES);
  const [header, ...rows] = state.entries;
  valid(equalShape(state, projectState(header, rows)));
}
