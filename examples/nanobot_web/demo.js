const form = document.querySelector("#composer");
const message = document.querySelector("#message");
const messages = document.querySelector("#messages");
const olderMessages = document.querySelector("#older-messages");
const historyControls = document.querySelector("#history-controls");
const loadOlder = document.querySelector("#load-older");
const historyStatus = document.querySelector("#history-status");
const member = document.querySelector("#member");
const send = document.querySelector("#send");
const reload = document.querySelector("#reload");
const status = document.querySelector("#status");
const runtime = document.querySelector("#runtime");
const provider = document.querySelector("#provider");
const runtimeNote = document.querySelector("#runtime-note");
const canUseLiveMode = window.isSecureContext && (
  location.protocol === "https:" || ["localhost", "127.0.0.1", "[::1]"].includes(location.hostname)
);
let backendSource = "Actionbase";
let graphAvailable;
let throughTurn = null;
let busy = false;
let literalInput = false;
let pendingTurn;
let runtimeLabels = new Map([["nanobot", "nanobot"]]);
let runtimeLiveEnabled = new Set();
let runtimeMetadata = new Map();
let providerModes = [{id: "demo", label: "Local stub", enabled: true}];
let defaultProvider = "demo";
let selectedProvider;
let historyScope;
let currentTurns = [];
let olderTurns = [];
let historyThroughTurn = null;
let nextHistoryBefore;
let historyRequest;

const traceStatus = document.querySelector("#trace-status");
const traceTurnTabs = document.querySelector("#trace-turn-tabs");
const traceTurnView = document.querySelector("#trace-turn-view");
const traceTabs = [...document.querySelectorAll(".trace-tabs [role=tab]")];
const traceView = document.querySelector("#trace-view");
const traceTimeLabel = document.querySelector("#trace-time-label");
const traceList = document.querySelector("#trace-events");
const requestEvents = document.querySelector("#request-events");
const pipelineEvents = document.querySelector("#pipeline-events");
const traceEmpty = document.querySelector("#trace-empty");
const traceDetail = document.querySelector("#trace-detail");
const traceDetailEmpty = document.querySelector("#trace-detail-empty");
const traceDetailsSection = document.querySelector("#trace-data");
const agentView = document.querySelector("#agent-view");
const agentActivity = document.querySelector("#agent-activity");
const agentEmpty = document.querySelector("#agent-empty");
const workspaceView = document.querySelector("#workspace-view");
const capabilitiesView = document.querySelector("#capabilities-view");
const workspaceEditors = [...workspaceView.querySelectorAll("[data-workspace-file]")];
const workspaceSource = document.querySelector("#workspace-source");
const workspaceStatus = document.querySelector("#workspace-status");
const workspaceSave = document.querySelector("#workspace-save");
const workspaceDraft = new Map();
const workspacePollMillis = 1600;
let workspaceRevision = null;
let workspaceSavedFiles = {};
let workspaceSaving = false;
let workspacePoll;
let workspaceTimer;
let workspacePollFailed = false;
const databaseView = document.querySelector("#database-view");
const databaseName = document.querySelector("#database-name");
const databaseTables = document.querySelector("#database-tables");
const databaseSchema = document.querySelector("#database-schema");
const databaseRows = document.querySelector("#database-rows");
const databaseRowsTitle = document.querySelector("#database-rows-title");
const databaseMode = document.querySelector("#database-mode");
const databasePrev = document.querySelector("#database-prev");
const databaseNext = document.querySelector("#database-next");
const databaseEditor = document.querySelector("#database-editor");
const databaseEditorTitle = document.querySelector("#database-editor-title");
const databaseFile = document.querySelector("#database-file");
const databaseRuntime = document.querySelector("#database-runtime");
const databaseKey = document.querySelector("#database-key");
const databaseCategory = document.querySelector("#database-category");
const databaseContent = document.querySelector("#database-content");
const databaseSave = document.querySelector("#database-save");
const databaseDelete = document.querySelector("#database-delete");
const databaseStatus = document.querySelector("#database-status");
let databaseMetadata;
let databaseTable;
let databasePage = {rows: [], nextCursor: null};
let databaseLoaded = false;
let databaseCursors = [null];
let databaseRead;
let databaseWriting = false;
const timeFormat = new Intl.DateTimeFormat("en-GB", {timeStyle: "medium"});
const pipelineComponents = new Set(["Kafka", "Redis", "Streaming worker", "SlateDB"]);
const modelRequestActions = new Set(["demo.request", "Request completion"]);
const modelResultActions = new Set(["demo.response", "Completion received", "Completion failed"]);
const componentLabels = new Map([
  ["Browser → Demo", "Client → Server"],
  ["Demo → Actionbase", "Server → Actionbase"],
  ["Demo → PostgreSQL", "Server → PostgreSQL"],
]);
const traceTurnLimit = 100;
let tracedTurnNumbers = [];
let scopedTraceEvents = [];
let loadedTraceScope;
let activeTraceTurn;
let displayedTraceTurn;
let expectedTraceTurn;
let traceTabSnapshot;
let traceEvents = [];
let traceSnapshot;
let agentSnapshot;
let traceMode = "timeline";
let selectedTrace;
let traceRequest;

function setBusy(value) {
  busy = value;
  send.disabled = busy || throughTurn === null || pendingTurn?.delivery === "accepted";
  runtime.disabled = busy || throughTurn === null;
  provider.disabled = busy || throughTurn === null;
  reload.disabled = busy;
  message.readOnly = busy;
  updateHistoryControls();
}

function setStatus(text, error = false) {
  status.textContent = text;
  status.classList.toggle("error", error);
}

async function call(path, options) {
  const response = await fetch(path, options);
  let result;
  try {
    result = await response.json();
  } catch (error) {
    if (response.ok) throw error;
  }
  if (!response.ok) {
    const error = new Error(result?.error || "The demo request failed.");
    error.status = response.status;
    error.deliveryUncertain = result?.deliveryUncertain === true || (result === undefined && response.status >= 500);
    error.interrupted = result?.interrupted === true;
    error.managedChangesPreserved = result?.managedChangesPreserved === true;
    throw error;
  }
  return result;
}

function updateWorkspaceControls() {
  for (const editor of workspaceEditors) editor.disabled = workspaceSaving || workspaceRevision === null;
  workspaceSave.disabled = workspaceSaving || workspaceRevision === null || !workspaceDraft.size;
}

function showWorkspaceFiles() {
  for (const editor of workspaceEditors) {
    const name = editor.dataset.workspaceFile;
    const text = workspaceDraft.get(name) ?? workspaceSavedFiles[name] ?? "";
    if (editor.value !== text) editor.value = text;
  }
}

function workspaceIsVisible() {
  return !workspaceView.hidden && !document.hidden;
}

function cancelWorkspacePoll() {
  clearTimeout(workspaceTimer);
  workspacePoll?.abort();
  workspacePoll = undefined;
}

function scheduleWorkspacePoll() {
  if (workspaceIsVisible()) workspaceTimer = setTimeout(refreshWorkspace, workspacePollMillis);
}

function applyWorkspaceSnapshot({revision, files}) {
  if (workspaceRevision !== null && revision <= workspaceRevision) return false;
  workspaceRevision = revision;
  workspaceSavedFiles = files;
  workspaceSource.textContent = `${backendSource} · Revision ${revision}`;
  showWorkspaceFiles();
  return true;
}

async function refreshWorkspace() {
  cancelWorkspacePoll();
  if (!workspaceIsVisible() || workspaceSaving) return;
  const controller = new AbortController();
  workspacePoll = controller;
  if (workspaceRevision === null) workspaceStatus.textContent = `Loading from ${backendSource}…`;
  try {
    const result = await call("api/workspace", {
      cache: "no-store",
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
    });
    if (workspacePoll !== controller) return;
    const changed = applyWorkspaceSnapshot(result);
    if (changed && workspaceDraft.size) {
      workspaceStatus.textContent = "Saved files changed. Your edits are still here.";
    } else if (changed || workspacePollFailed) {
      workspaceStatus.textContent = workspaceDraft.size ? "Unsaved edits." : "Workspace up to date.";
    }
    workspacePollFailed = false;
  } catch (error) {
    if (workspacePoll === controller) {
      workspacePollFailed = true;
      workspaceStatus.textContent = `Could not check ${backendSource}. Retrying automatically.`;
    }
  } finally {
    if (workspacePoll === controller) {
      workspacePoll = undefined;
      updateWorkspaceControls();
      scheduleWorkspacePoll();
    }
  }
}

async function saveWorkspace() {
  if (workspaceSaving || !workspaceDraft.size) return;
  cancelWorkspacePoll();
  workspaceSaving = true;
  updateWorkspaceControls();
  workspaceStatus.textContent = `Saving to ${backendSource}…`;
  const edits = Object.fromEntries(workspaceDraft);
  try {
    for (let attempt = 0; attempt < 3; attempt++) {
      const latest = await call("api/workspace", {cache: "no-store", signal: AbortSignal.timeout(5000)});
      applyWorkspaceSnapshot(latest);
      try {
        const result = await call("api/workspace", {
          method: "PUT",
          headers: {"Content-Type": "application/json"},
          body: JSON.stringify({revision: workspaceRevision, files: {...workspaceSavedFiles, ...edits}}),
          signal: AbortSignal.timeout(5000),
        });
        workspaceDraft.clear();
        applyWorkspaceSnapshot(result);
        showWorkspaceFiles();
        workspaceStatus.textContent = "Workspace saved.";
        return;
      } catch (error) {
        if (error.status !== 409 || attempt === 2) throw error;
      }
    }
  } catch (error) {
    workspaceStatus.textContent = error.status === 409
      ? "Workspace changed again. Your edits are still here. Try Save again."
      : "Could not save. Your edits are still here.";
  } finally {
    workspaceSaving = false;
    updateWorkspaceControls();
    scheduleWorkspacePoll();
  }
}

for (const editor of workspaceEditors) {
  editor.addEventListener("input", () => {
    const name = editor.dataset.workspaceFile;
    if (editor.value === (workspaceSavedFiles[name] ?? "")) workspaceDraft.delete(name);
    else workspaceDraft.set(name, editor.value);
    workspaceStatus.textContent = workspaceDraft.size ? "Unsaved edits." : "Workspace up to date.";
    updateWorkspaceControls();
  });
}
workspaceSave.addEventListener("click", saveWorkspace);
document.addEventListener("visibilitychange", () => {
  if (workspaceIsVisible()) refreshWorkspace();
  else cancelWorkspacePoll();
});

function explorerUrl(table, cursor) {
  const params = new URLSearchParams();
  if (table) params.set("table", table);
  if (table === "memory_entries") params.set("runtime", databaseRuntime.value);
  if (cursor) params.set("cursor", cursor);
  return params.size ? `api/explorer?${params}` : "api/explorer";
}

function explorerOperations() {
  return databaseMetadata?.operations?.[databaseTable] ?? [];
}

function selectedWorkspaceFile() {
  const props = databasePage.rows[0]?.properties;
  const property = databaseFile.value.slice(0, -3).toLowerCase();
  return props?.[property];
}

function updateExplorerControls() {
  const workspace = databaseTable === "workspace";
  const memory = databaseTable === "memory_entries";
  const operations = explorerOperations();
  const workspacePresent = typeof selectedWorkspaceFile() === "string";
  const busy = databaseWriting || Boolean(databaseRead);
  const allowed = workspace
    ? operations.includes(workspacePresent ? "update" : "create")
    : memory && (operations.includes("create") || operations.includes("update"));
  databaseEditor.hidden = !allowed && !operations.includes("delete");
  databaseEditorTitle.textContent = workspace ? "Workspace file" : "Memory entry";
  document.querySelector("#database-file-field").hidden = !workspace;
  document.querySelector("#database-key-field").hidden = !memory;
  document.querySelector("#database-category-field").hidden = !memory;
  document.querySelector("#database-runtime-field").hidden = !memory;
  databaseRuntime.disabled = busy;
  for (const field of [databaseFile, databaseKey, databaseCategory, databaseContent]) field.disabled = busy;
  databaseSave.disabled = busy || !databaseLoaded || !allowed || (memory && !databaseKey.value.trim());
  databaseSave.textContent = workspace ? (workspacePresent ? "Update file" : "Create file") : "Save entry";
  databaseDelete.disabled = busy || !databaseLoaded || !operations.includes("delete") ||
    (workspace ? !workspacePresent : !databaseKey.value.trim());
  databaseDelete.textContent = workspace ? "Delete file" : "Delete entry";
  databasePrev.disabled = busy || databaseCursors.length <= 1;
  databaseNext.disabled = busy || databasePage.nextCursor === null;
  databasePrev.parentElement.hidden = databaseTable !== "conversation_turns";
}

function fillWorkspaceEditor() {
  databaseContent.value = selectedWorkspaceFile() ?? "";
  updateExplorerControls();
}

function fillMemoryEditor(properties = {}) {
  databaseKey.value = properties.key ?? "";
  databaseCategory.value = properties.category ?? "";
  databaseContent.value = properties.content ?? "";
  updateExplorerControls();
}

function renderExplorerRows() {
  databaseRowsTitle.textContent = `Rows (${databasePage.rows.length})`;
  databaseRows.replaceChildren();
  if (!databasePage.rows.length) {
    const empty = document.createElement("li");
    empty.className = "database-empty";
    empty.textContent = "No rows for this member.";
    databaseRows.append(empty);
  }
  for (const row of databasePage.rows) {
    const item = document.createElement("li");
    const details = document.createElement("details");
    const summary = document.createElement("summary");
    const body = document.createElement("pre");
    summary.textContent = databaseTable === "memory_entries"
      ? `${row.properties.key} · Revision ${row.version}`
      : `${row.source} → ${row.target} · Version ${row.version}`;
    body.textContent = JSON.stringify(row, null, 2);
    body.tabIndex = 0;
    details.append(summary, body);
    if (databaseTable === "memory_entries" && explorerOperations().includes("update")) {
      const edit = document.createElement("button");
      edit.type = "button";
      edit.className = "database-edit-row";
      edit.textContent = "Edit entry";
      edit.addEventListener("click", () => {
        if (databaseWriting || databaseRead) return;
        fillMemoryEditor(row.properties);
        databaseKey.focus();
      });
      details.append(edit);
    }
    item.append(details);
    databaseRows.append(item);
  }
}

function cancelExplorerRead() {
  databaseRead?.abort();
  databaseRead = undefined;
}

async function loadExplorerRows({preserveDraft = false} = {}) {
  if (!databaseTable || databaseView.hidden) return;
  cancelExplorerRead();
  const controller = new AbortController();
  databaseRead = controller;
  databaseStatus.textContent = `Reading ${backendSource} rows…`;
  updateExplorerControls();
  try {
    const result = await call(explorerUrl(databaseTable, databaseCursors.at(-1)), {
      cache: "no-store", signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
    });
    if (databaseRead !== controller) return;
    databasePage = result;
    databaseLoaded = true;
    renderExplorerRows();
    if (!preserveDraft) {
      if (databaseTable === "workspace") fillWorkspaceEditor();
      if (databaseTable === "memory_entries") fillMemoryEditor();
    }
    databaseStatus.textContent = `Rows loaded from ${backendSource}.`;
  } catch (error) {
    if (databaseRead === controller) databaseStatus.textContent = `Could not read ${backendSource} rows.`;
  } finally {
    if (databaseRead === controller) {
      databaseRead = undefined;
      updateExplorerControls();
    }
  }
}

function selectExplorerTable(descriptor) {
  if (databaseWriting) return;
  databaseTable = descriptor.table;
  databasePage = {rows: [], nextCursor: null};
  databaseLoaded = false;
  databaseCursors = [null];
  for (const button of databaseTables.children) {
    button.setAttribute("aria-pressed", String(button.dataset.databaseTable === databaseTable));
  }
  databaseSchema.textContent = JSON.stringify(descriptor.schema, null, 2);
  databaseSchema.parentElement.hidden = false;
  databaseRows.parentElement.hidden = false;
  databaseMode.textContent = explorerOperations().some((operation) => operation !== "read")
    ? "Member-scoped editing" : "Browse only";
  if (databaseTable === "workspace") fillWorkspaceEditor();
  if (databaseTable === "memory_entries") fillMemoryEditor();
  renderExplorerRows();
  loadExplorerRows();
}

async function openExplorer() {
  if (databaseWriting) return;
  cancelExplorerRead();
  if (!graphAvailable) {
    databaseStatus.textContent = graphAvailable === undefined
      ? "Checking database capabilities…" : `Graph Explorer is unavailable on ${backendSource}.`;
    return;
  }
  const controller = new AbortController();
  databaseRead = controller;
  databaseStatus.textContent = "Reading managed tables…";
  try {
    const metadata = await call(explorerUrl(), {
      cache: "no-store", signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
    });
    if (databaseRead !== controller) return;
    databaseMetadata = metadata;
    databaseName.textContent = metadata.database.database;
    const runtimes = metadata.memoryRuntimes ?? [];
    const previousRuntime = databaseRuntime.value;
    databaseRuntime.replaceChildren(...runtimes.map((name) => new Option(name, name)));
    if (runtimes.includes(previousRuntime)) databaseRuntime.value = previousRuntime;
    databaseTables.replaceChildren(...metadata.tables.map((descriptor) => {
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = descriptor.table;
      button.dataset.databaseTable = descriptor.table;
      button.addEventListener("click", () => selectExplorerTable(descriptor));
      return button;
    }));
    databaseRead = undefined;
    const initial = metadata.tables.find((table) => table.table === databaseTable) ?? metadata.tables[0];
    if (initial) selectExplorerTable(initial);
    else databaseStatus.textContent = "No managed tables found.";
  } catch (error) {
    if (databaseRead === controller) databaseStatus.textContent = "Could not read managed tables.";
  } finally {
    if (databaseRead === controller) {
      databaseRead = undefined;
      updateExplorerControls();
    }
  }
}

async function writeExplorerRow(remove) {
  if (databaseWriting || databaseRead) return;
  const workspace = databaseTable === "workspace";
  const item = workspace ? databaseFile.value : databaseKey.value;
  if (remove && !window.confirm(`Delete ${item} from this member’s ${backendSource} data?`)) return;
  const method = remove ? "DELETE" : (workspace && typeof selectedWorkspaceFile() === "string" ? "PUT" : "POST");
  const body = workspace
    ? {revision: databasePage.rows[0]?.version ?? 0, file: item}
    : {key: item};
  if (!remove) {
    body.content = databaseContent.value;
    if (!workspace && databaseCategory.value) body.category = databaseCategory.value;
  }
  databaseWriting = true;
  updateExplorerControls();
  try {
    await call(explorerUrl(databaseTable), {
      method,
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
    });
    await loadExplorerRows();
    databaseStatus.textContent = `${remove ? "Deleted from" : "Saved to"} ${backendSource}.`;
  } catch (error) {
    if (error.status === 409) {
      await loadExplorerRows({preserveDraft: true});
      databaseStatus.textContent = "Saved data changed. Review the latest row before saving again.";
    } else {
      databaseStatus.textContent = remove ? "Could not delete the row." : "Could not save. Your edit is still here.";
    }
  } finally {
    databaseWriting = false;
    updateExplorerControls();
  }
}

databaseFile.addEventListener("change", fillWorkspaceEditor);
databaseKey.addEventListener("input", updateExplorerControls);
databaseRuntime.addEventListener("change", () => {
  databaseCursors = [null];
  databaseLoaded = false;
  fillMemoryEditor();
  loadExplorerRows();
});
databasePrev.addEventListener("click", () => {
  if (databasePrev.disabled) return;
  databaseCursors.pop();
  loadExplorerRows();
});
databaseNext.addEventListener("click", () => {
  if (databaseNext.disabled) return;
  databaseCursors.push(databasePage.nextCursor);
  loadExplorerRows();
});
databaseEditor.addEventListener("submit", (event) => {
  event.preventDefault();
  if (!databaseSave.disabled) writeExplorerRow(false);
});
databaseDelete.addEventListener("click", () => writeExplorerRow(true));

function updateRuntime() {
  const name = runtimeLabels.get(runtime.value);
  message.placeholder = `Tell ${name} something to remember…`;
  renderProviders();
}

function updateProvider() {
  const demo = provider.value === "demo";
  runtimeNote.textContent = demo ? "Local stub" : "OpenAI";
}

function renderProviders() {
  const selected = selectedProvider ?? defaultProvider;
  const options = providerModes.map(({id, label, enabled}) => {
    const liveMode = id === "live";
    const available = enabled && (!liveMode || (canUseLiveMode && runtimeLiveEnabled.has(runtime.value)));
    let text = label;
    if (liveMode && !canUseLiveMode) text = `${label} (HTTPS or localhost required)`;
    else if (!enabled) text = `${label} (server setup required)`;
    else if (!available) text = `${label} (unsupported by runtime)`;
    const option = new Option(text, id);
    option.disabled = !available;
    return option;
  });
  provider.replaceChildren(...options);
  provider.value = options.some((option) => option.value === selected && !option.disabled) ? selected : "demo";
  updateProvider();
}

function renderRuntimes(runtimes) {
  const selected = runtime.value;
  runtimeLabels = new Map(runtimes.map(({id, label}) => [id, label]));
  runtimeLiveEnabled = new Set(runtimes.filter(({liveEnabled}) => liveEnabled).map(({id}) => id));
  runtimeMetadata = new Map(runtimes.map((info) => [info.id, info]));
  runtime.replaceChildren(...runtimes.map(({id, label, enabled}) => {
    const option = new Option(enabled ? label : `${label} (setup required)`, id);
    option.disabled = !enabled;
    return option;
  }));
  runtime.value = runtimes.some(({id, enabled}) => id === selected && enabled)
    ? selected : (runtimes.find(({enabled}) => enabled)?.id ?? "");
  updateRuntime();
}

function messageBubble(row, label) {
  const bubble = document.createElement("article");
  bubble.className = row.role === "user" ? "message user" : "message";
  const author = document.createElement("span");
  author.className = "message-author";
  author.textContent = row.role === "user" ? "You" : label;
  const formatted = row.role === "assistant" && typeof row.assistantHtml === "string";
  const body = document.createElement(formatted ? "div" : "p");
  body.className = "message-body";
  if (formatted) {
    body.classList.add("assistant-markdown");
    body.innerHTML = row.assistantHtml;
  } else {
    body.textContent = row.content;
  }
  bubble.append(author, body);
  return bubble;
}

function setDelivery(delivery, label) {
  pendingTurn.delivery = delivery;
  pendingTurn.bubble.dataset.delivery = delivery;
  pendingTurn.caption.textContent = label;
}

function showSubmittedMessage(request) {
  pendingTurn?.bubble.remove();
  const bubble = messageBubble({role: "user", content: request.message});
  const caption = document.createElement("p");
  caption.className = "message-delivery";
  bubble.append(caption);
  pendingTurn = {request, draft: message.value, turn: request.throughTurn + 1, bubble, caption};
  setDelivery("sending", "Sending…");
  message.value = "";
  messages.querySelector(".empty")?.remove();
  messages.append(bubble);
  messages.scrollTop = messages.scrollHeight;
}

function reconcileSubmittedMessage(state) {
  if (!pendingTurn) return;
  const {request, draft, turn, delivery} = pendingTurn;
  if (state.throughTurn < turn) return;
  const saved = state.turns.some((item) => item.turn === turn && item.payload.requestId === request.requestId);
  if (!saved) return;
  if (delivery === "failed" && message.value === draft) message.value = "";
  pendingTurn = undefined;
}

function appendTurnBubbles(fragment, turns) {
  for (const turn of turns) {
    const id = turn.payload.runtime ?? "nanobot";
    const label = id === "nanobot" ? "Nanobot" : runtimeLabels.get(id) ?? "Agent";
    for (const [index, row] of turn.payload.messages.entries()) {
      const bubble = messageBubble(row, label);
      bubble.dataset.eventId = turn.eventId;
      bubble.dataset.turn = turn.turn;
      bubble.dataset.messageIndex = index;
      fragment.append(bubble);
    }
  }
}

function historyCursor(value) {
  return typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value);
}

function updateHistoryControls() {
  const more = historyThroughTurn !== null && nextHistoryBefore !== null;
  loadOlder.hidden = !more;
  loadOlder.setAttribute("aria-disabled", String(busy || historyRequest !== undefined));
  historyControls.hidden = !more && !historyStatus.textContent;
}

function setHistoryStatus(text, error = false) {
  historyStatus.textContent = text;
  historyStatus.classList.toggle("error", error);
}

function cancelOlderRequest() {
  if (!historyRequest) return;
  historyRequest.abort();
  historyRequest = undefined;
  setHistoryStatus("");
  updateHistoryControls();
}

function visibleMessage() {
  const top = messages.getBoundingClientRect().top;
  for (const bubble of messages.querySelectorAll(".message[data-event-id]")) {
    const bounds = bubble.getBoundingClientRect();
    if (bounds.bottom > top) return {bubble, top: bounds.top};
  }
  return null;
}

function restoreMessagePosition(anchor, bubble) {
  messages.scrollTop += bubble.getBoundingClientRect().top - anchor.top;
}

function updateHistory(state) {
  const scope = `${state.backend ?? "actionbase"}:${state.memberId}`;
  const next = state.turns;
  const previous = [...olderTurns, ...currentTurns];
  const first = next.length ? previous.findIndex((turn) => turn.eventId === next[0].eventId) : -1;
  const overlaps = historyScope === scope && first >= 0 && previous.length - first <= next.length
    && previous.slice(first).every((turn, index) => turn.eventId === next[index].eventId);
  if (overlaps) {
    olderTurns = previous.slice(0, first);
  } else {
    cancelOlderRequest();
    if (historyScope !== undefined && historyScope !== scope) pendingTurn = undefined;
    olderTurns = [];
    historyThroughTurn = historyCursor(state.historyThroughTurn) ? state.historyThroughTurn : null;
    nextHistoryBefore = undefined;
    setHistoryStatus("");
  }
  currentTurns = next;
  historyScope = scope;
  updateHistoryControls();
  return overlaps;
}

async function loadEarlierTurns() {
  if (busy || historyRequest || historyThroughTurn === null || nextHistoryBefore === null) return;
  const request = new AbortController();
  const anchorThrough = historyThroughTurn;
  const before = nextHistoryBefore;
  historyRequest = request;
  setHistoryStatus("Loading earlier turns…");
  updateHistoryControls();
  const query = new URLSearchParams({throughTurn: anchorThrough});
  if (before !== undefined) query.set("beforeTurn", before);
  try {
    const page = await call(`api/history?${query}`, {signal: request.signal});
    if (historyRequest !== request) return;
    if (page?.throughTurn !== anchorThrough || !Array.isArray(page.turns)
      || (page.beforeTurn !== null && (!historyCursor(page.beforeTurn)
        || BigInt(page.beforeTurn) > BigInt(anchorThrough)
        || (before !== undefined && BigInt(page.beforeTurn) >= BigInt(before))))
      || page.turns.some((turn) => typeof turn?.eventId !== "string")) {
      throw new Error("The earlier history page is unavailable.");
    }
    const seen = new Set([...olderTurns, ...currentTurns].map((turn) => turn.eventId));
    const added = [];
    for (const turn of page.turns) {
      if (seen.has(turn.eventId)) continue;
      seen.add(turn.eventId);
      added.push(turn);
    }
    const anchor = visibleMessage();
    const focused = document.activeElement === loadOlder;
    const fragment = document.createDocumentFragment();
    appendTurnBubbles(fragment, added);
    olderTurns = [...added, ...olderTurns];
    olderMessages.prepend(fragment);
    olderMessages.hidden = !olderTurns.length;
    nextHistoryBefore = page.beforeTurn;
    if (page.beforeTurn === null) {
      setHistoryStatus("Start of conversation.");
    } else {
      setHistoryStatus(`${added.length} earlier ${added.length === 1 ? "turn" : "turns"} loaded.`);
    }
    updateHistoryControls();
    if (anchor) {
      restoreMessagePosition(anchor, anchor.bubble);
      if (focused) {
        anchor.bubble.tabIndex = -1;
        anchor.bubble.focus({preventScroll: true});
      }
    }
  } catch {
    if (historyRequest === request) setHistoryStatus("Earlier turns could not load. Please try again.", true);
  } finally {
    if (historyRequest === request) {
      historyRequest = undefined;
      updateHistoryControls();
    }
  }
}

function render(anchor) {
  const older = document.createDocumentFragment();
  appendTurnBubbles(older, olderTurns);
  olderMessages.replaceChildren(older);
  olderMessages.hidden = !olderTurns.length;
  const history = document.createDocumentFragment();
  appendTurnBubbles(history, currentTurns);
  if (pendingTurn) {
    history.append(pendingTurn.bubble);
  } else if (!currentTurns.length) {
    const empty = document.createElement("p");
    empty.className = "empty";
    empty.textContent = "No turns yet. Send your first message below.";
    history.append(empty);
  }
  messages.replaceChildren(historyControls, olderMessages, history);
  const bubble = anchor && Array.from(messages.querySelectorAll(".message[data-event-id]")).find((row) =>
    row.dataset.eventId === anchor.bubble.dataset.eventId
    && row.dataset.messageIndex === anchor.bubble.dataset.messageIndex);
  if (bubble) restoreMessagePosition(anchor, bubble);
  else messages.scrollTop = messages.scrollHeight;
}

function renderBackend(state) {
  const postgres = state.backend === "postgres";
  const supportsGraph = state.capabilities?.graph ?? !postgres;
  const graphChanged = supportsGraph !== graphAvailable;
  backendSource = postgres ? "PostgreSQL" : "Actionbase";
  graphAvailable = supportsGraph;
  const name = postgres ? "PostgreSQL · Agent chat" : "Actionbase Agent Store";
  document.title = name;
  document.querySelector("#backend-name").textContent = postgres ? backendSource : name;
  document.querySelector("#backend-intro").textContent = `Switch runtimes while keeping the same conversation in ${backendSource}.`;
  document.querySelector("#capability-backend").hidden = !postgres;
  document.querySelector("#pipeline-lane-title").textContent = postgres ? "PostgreSQL storage" : "Data pipeline";
  document.querySelector("#pipeline-empty").textContent = postgres ? "No PostgreSQL events yet." : "No pipeline events yet.";
  if (workspaceRevision === null) workspaceSource.textContent = backendSource;
  if (!databaseMetadata) databaseName.textContent = backendSource;
  if (graphChanged && !databaseView.hidden) openExplorer();
}

async function refresh({followLatest = false} = {}) {
  cancelOlderRequest();
  setStatus("Reading history…");
  const attempts = 8;
  let state;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      state = await call("api/state");
      break;
    } catch (error) {
      if (error.status !== 503 || attempt === attempts) throw error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  const nearEnd = messages.scrollHeight - messages.scrollTop - messages.clientHeight < 32;
  const anchor = !followLatest && !nearEnd ? visibleMessage() : null;
  const overlaps = updateHistory(state);
  renderBackend(state);
  throughTurn = state.throughTurn;
  literalInput = state.literalInput === true;
  reconcileSubmittedMessage(state);
  member.textContent = `Member ${state.memberId}`;
  providerModes = state.providerModes ?? providerModes;
  defaultProvider = state.defaultProvider ?? "demo";
  renderRuntimes(state.runtimes);
  render(overlaps ? anchor : null);
  if (traceMode === "agent") renderAgentActivity();
  const count = state.turns.length;
  if (pendingTurn?.delivery === "accepted") {
    setStatus("Turn accepted. Reload history to see the reply.");
  } else {
    setStatus(`${count} recent ${count === 1 ? "turn" : "turns"} from ${backendSource === "Actionbase" ? "Agent Store" : backendSource}.`);
  }
}

async function load() {
  if (busy) return;
  setBusy(true);
  try {
    await refresh();
  } catch (error) {
    setStatus(error.message, true);
  } finally {
    setBusy(false);
  }
}

message.addEventListener("keydown", (event) => {
  if (event.key !== "Enter" || event.shiftKey || event.isComposing || event.keyCode === 229) return;
  event.preventDefault();
  if (!send.disabled) form.requestSubmit(send);
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const draft = message.value;
  if (send.disabled || !draft.trim()) return;
  const text = literalInput ? draft : draft.trim();
  const request = {message: text, throughTurn, runtime: runtime.value, provider: provider.value};
  const previous = pendingTurn?.request;
  const retry = pendingTurn?.deliveryUncertain && previous.throughTurn === request.throughTurn;
  if (retry && (previous.message !== request.message || previous.runtime !== request.runtime
    || previous.provider !== request.provider)) {
    setStatus("Previous delivery is unconfirmed. Reload history or retry the original message, runtime, and model.", true);
    return;
  }
  request.requestId = retry ? previous.requestId : Array.from(
    crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, "0"),
  ).join("");
  setBusy(true);
  cancelOlderRequest();
  showSubmittedMessage(request);
  expectedTraceTurn = throughTurn + 1;
  activeTraceTurn = expectedTraceTurn;
  renderTraceTurn();
  refreshTrace();
  setStatus(`Running ${runtimeLabels.get(runtime.value)}…`);
  let accepted = false;
  try {
    const result = await call("api/turns", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(request),
    });
    if (!Number.isSafeInteger(result?.throughTurn) || result.throughTurn !== request.throughTurn + 1) {
      throw new Error("Turn acknowledgment unavailable. Reload history before sending another message.");
    }
    accepted = true;
    throughTurn = result.throughTurn;
    setDelivery("accepted", "Sent · Waiting for history");
    if (workspaceIsVisible() && !workspaceSaving) refreshWorkspace();
    await refresh({followLatest: true});
    if (!pendingTurn && Number.isSafeInteger(result.workspaceRevision)) {
      setStatus(`Workspace saved to ${backendSource} · Revision ${result.workspaceRevision}`);
    }
  } catch (error) {
    if (workspaceIsVisible() && !workspaceSaving) refreshWorkspace();
    if (!accepted) {
      pendingTurn.deliveryUncertain = error.status !== 409
        && (retry || error.deliveryUncertain || error.status === undefined);
      if (error.interrupted) {
        setDelivery("failed", error.managedChangesPreserved ? "Turn interrupted · Saved changes kept" : "Turn interrupted");
      } else {
        setDelivery("failed", "Send failed");
        message.value = pendingTurn.draft;
      }
      expectedTraceTurn = undefined;
      renderTraceTurn();
    }
    setStatus(accepted ? "Turn accepted. Reload history to see the reply." : error.message, true);
  } finally {
    setBusy(false);
    message.focus();
    refreshTrace();
  }
});

function renderTraceDetail() {
  traceDetailEmpty.hidden = Boolean(selectedTrace);
  traceDetail.hidden = !selectedTrace;
  if (!selectedTrace) return;
  const submission = selectedTrace.eventId && (isPipelineStep(selectedTrace) || selectedTrace.component === "Actionbase")
    ? traceEvents.findLast((event) =>
      event.eventId === selectedTrace.eventId && event.memberId === selectedTrace.memberId
      && event.component === "Server → Actionbase" && event.action === "POST turn completed")
    : undefined;
  const details = submission?.detail.request ? {
    ...selectedTrace,
    relatedRequest: {
      source: "Server → Actionbase",
      body: submission.detail.request,
    },
  } : selectedTrace;
  const contents = JSON.stringify(details, null, 2);
  if (traceDetail.textContent !== contents) traceDetail.textContent = contents;
}

function inspectTrace(event, row) {
  selectedTrace = event;
  traceList.querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
  row?.setAttribute("aria-pressed", "true");
  renderTraceDetail();
  traceDetail.scrollTop = 0;
}

function isPipelineStep({component, action}) {
  return pipelineComponents.has(component) || (component === "Actionbase" && action === "merge")
    || component === "Server → PostgreSQL" || component === "PostgreSQL";
}

function traceOutcome({component, action, detail}) {
  if (component === "Redis") {
    if (action === "read") return detail.status;
    if (action === "cache.append" && Number.isInteger(detail.configuredTtlSeconds)) {
      return `TTL setting ${detail.configuredTtlSeconds} s`;
    }
  }
  if (component === "Actionbase" && action === "merge" && Number.isInteger(detail.servedFromRedis)) {
    return `Redis ${detail.servedFromRedis} · SlateDB ${detail.servedFromSlateDB}`;
  }
  if (component === "Server → PostgreSQL" || component === "PostgreSQL") {
    return typeof detail.status === "string" ? detail.status : undefined;
  }
  return undefined;
}

function renderTraceLane(list, events, resetScroll) {
  const scrollTop = list.scrollTop;
  const lastRowVisible = list.scrollHeight - scrollTop - list.clientHeight < 24;
  const first = traceEvents[0]?.at ?? 0;
  const extent = (traceEvents.at(-1)?.at ?? first) - first;
  const rows = document.createDocumentFragment();
  const activeRow = list.contains(document.activeElement) ? document.activeElement : null;
  let focusRow;
  for (const [index, trace] of events.entries()) {
    const elapsed = trace.at - first;
    const item = document.createElement("li");
    const row = document.createElement("button");
    row.type = "button";
    row.className = "trace-row";
    row.setAttribute("aria-pressed", trace === selectedTrace ? "true" : "false");
    row.setAttribute("aria-controls", "trace-detail");
    row.addEventListener("click", () => inspectTrace(trace, row));
    if (activeRow === list.children[index]?.firstElementChild) focusRow = row;

    const label = document.createElement("span");
    label.className = "trace-label";
    const component = document.createElement("span");
    component.className = "trace-component";
    component.dataset.component = trace.component;
    component.textContent = trace.component;
    const action = document.createElement("span");
    action.className = "trace-action";
    action.textContent = trace.action;
    label.append(component, action);
    const outcome = traceOutcome(trace);
    row.title = [trace.component, trace.action, outcome].filter(Boolean).join(" · ");
    if (outcome) {
      const status = document.createElement("span");
      status.className = "trace-outcome";
      status.textContent = outcome;
      label.append(status);
    }

    const clock = document.createElement("span");
    clock.className = "trace-clock";
    if (traceMode === "timeline") {
      const bar = document.createElement("progress");
      bar.max = Math.max(extent, 1);
      bar.value = elapsed;
      bar.setAttribute("aria-hidden", "true");
      clock.textContent = `+${elapsed.toLocaleString("en-US")} ms`;
      clock.append(bar);
    } else {
      clock.textContent = `${timeFormat.format(trace.at)}.${String(trace.at % 1000).padStart(3, "0")}`;
    }
    row.append(label, clock);
    item.append(row);
    rows.append(item);
  }
  list.replaceChildren(rows);
  list.nextElementSibling.hidden = events.length > 0;
  list.scrollTop = resetScroll || lastRowVisible ? list.scrollHeight : scrollTop;
  if (activeRow) (focusRow ?? traceTabs.find((tab) => tab.dataset.view === traceMode)).focus({preventScroll: true});
}

function renderTrace(resetScroll = false) {
  const requests = [];
  const pipeline = [];
  for (const event of traceEvents) {
    (isPipelineStep(event) ? pipeline : requests).push(event);
  }
  traceList.hidden = traceEvents.length === 0;
  traceEmpty.hidden = !traceList.hidden;
  renderTraceLane(requestEvents, requests, resetScroll);
  renderTraceLane(pipelineEvents, pipeline, resetScroll);
}

function groupAgentEvents(events, idField) {
  const groups = new Map();
  let legacyRequest;
  for (const [index, event] of events.entries()) {
    const id = event.detail[idField];
    let key = id == null ? `${event.action}:${event.at}:${index}` : `id:${id}`;
    if (id == null && idField === "requestId") {
      if (modelRequestActions.has(event.action)) {
        legacyRequest = legacyRequest === undefined ? key : null;
      } else if (modelResultActions.has(event.action)) {
        key = legacyRequest ?? key;
        legacyRequest = undefined;
      }
    }
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(event);
  }
  return groups;
}

function agentEventStatus(events) {
  const latest = events.at(-1);
  const outcome = latest.detail.status ?? latest.detail.error;
  const expressedOutcome = latest.action.endsWith(" completed") ? "completed"
    : latest.action.endsWith(" failed") ? "failed" : null;
  const parts = [typeof outcome === "number" ? `HTTP ${outcome}` : outcome ?? expressedOutcome];
  if (Number.isFinite(latest.detail.durationMs)) parts.push(`${latest.detail.durationMs} ms`);
  return parts.filter((part) => part != null).join(" · ");
}

function renderAgentActivity(reset = false) {
  const runtimeByLabel = new Map(Array.from(runtimeMetadata.values(), (info) => [info.label.toLowerCase(), info]));
  const findRuntime = (name) => {
    const key = name?.toLowerCase();
    return runtimeMetadata.get(key) ?? runtimeByLabel.get(key);
  };
  const runtimeEvents = traceEvents.filter(({action}) => action.startsWith("Run turn "));
  const modelEvents = traceEvents.filter(({component}) => component === "Model");
  const toolEvents = traceEvents.filter(({component}) => component === "Tool");
  const nativeEvents = traceEvents.filter(({component, action}) => !action.startsWith("Run turn ")
    && (component === "Runtime" || findRuntime(component)));
  const latestRun = runtimeEvents.at(-1);
  const runtimeID = latestRun?.component ?? traceEvents.find(({detail}) => typeof detail.runtime === "string")?.detail.runtime
    ?? nativeEvents.find(({component}) => component !== "Runtime")?.component;
  const runtimeInfo = findRuntime(runtimeID);
  const startedAt = traceEvents[0]?.at;
  const snapshot = JSON.stringify([activeTraceTurn, startedAt, runtimeID, runtimeInfo, runtimeEvents, modelEvents, toolEvents, nativeEvents]);
  if (!reset && snapshot === agentSnapshot) return;
  agentSnapshot = snapshot;
  agentEmpty.hidden = runtimeEvents.length + modelEvents.length + toolEvents.length + nativeEvents.length > 0;
  if (!agentEmpty.hidden) {
    agentActivity.replaceChildren();
    return;
  }

  const focusedKey = agentActivity.contains(document.activeElement)
    ? document.activeElement.closest("details")?.dataset.activityKey : undefined;
  const expanded = new Set(reset ? [] : Array.from(agentActivity.querySelectorAll("details[open]"),
    (card) => card.dataset.activityKey));
  const scrollTop = reset ? 0 : agentView.scrollTop;
  let focusedSummary;
  const fragment = document.createDocumentFragment();
  const actor = runtimeInfo?.label ?? runtimeID;
  const mode = latestRun?.detail.provider ?? modelEvents.find(({detail}) => detail.mode)?.detail.mode;

  function section(title, empty) {
    const block = document.createElement("section");
    block.className = "agent-section";
    const heading = document.createElement("h3");
    heading.textContent = title;
    block.append(heading);
    if (empty) {
      const message = document.createElement("p");
      message.textContent = empty;
      block.append(message);
    }
    fragment.append(block);
    return block;
  }

  function card(block, key, title, meta, entries) {
    const details = document.createElement("details");
    details.className = "agent-card";
    details.dataset.activityKey = key;
    details.open = expanded.has(key);
    const summary = document.createElement("summary");
    summary.textContent = title;
    if (meta) {
      const label = document.createElement("span");
      label.className = "agent-meta";
      label.textContent = ` ${meta}`;
      summary.append(label);
    }
    details.append(summary);
    for (const {heading, payload} of entries) {
      const panel = document.createElement("div");
      panel.className = "agent-payload";
      const title = document.createElement("h4");
      title.textContent = heading;
      const body = document.createElement("pre");
      body.tabIndex = 0;
      body.textContent = JSON.stringify(payload, null, 2);
      panel.append(title, body);
      details.append(panel);
    }
    block.append(details);
    if (key === focusedKey) focusedSummary = summary;
  }

  const runtimeSection = section("Runtime", actor ? null : "No runtime recorded for this turn.");
  if (actor) {
    const info = [mode === "demo" ? "Local stub" : mode === "live" ? "OpenAI" : mode];
    if (runtimeEvents.length) info.push(agentEventStatus(runtimeEvents));
    card(runtimeSection, "runtime", actor, info.filter(Boolean).join(" · "),
      runtimeEvents.map(({action, detail}) => ({heading: action, payload: detail})));
  }

  const calls = [];
  for (const [key, events] of groupAgentEvents(modelEvents, "requestId")) {
    const model = events.find(({detail}) => detail.model)?.detail.model
      ?? events.find(({detail}) => detail.payload?.model)?.detail.payload.model;
    const stub = events.some(({action, detail}) => action.startsWith("demo.") || detail.mode === "stub");
    calls.push({key: `model:${key}`, title: `Model · ${model ?? (stub ? "Local stub" : events[0].action)}`, events});
  }

  for (const [key, events] of groupAgentEvents(toolEvents, "callId")) {
    const tool = events.find(({detail}) => detail.name)?.detail.name;
    calls.push({key: `tool:${key}`, title: `Tool · ${tool ?? events[0].action}`, events});
  }

  for (const [index, event] of nativeEvents.entries()) {
    calls.push({key: `native:${event.at}:${index}`, title: `Runtime · ${event.action}`, events: [event]});
  }

  const sequence = section("Calls", calls.length ? null : "No model, tool, or adapter calls recorded for this turn.");
  calls.sort((left, right) => left.events[0].at - right.events[0].at);
  for (const {key, title, events} of calls) {
    const elapsed = events[0].at - startedAt;
    const meta = [actor, `+${elapsed} ms`, agentEventStatus(events)].filter(Boolean).join(" · ");
    card(sequence, key, title, meta, events.map(({action, detail}) => ({
      heading: action === "tool.call" ? "Arguments" : action === "tool.result" ? "Result" : action,
      payload: detail,
    })));
  }
  if (calls.length && !toolEvents.length) {
    const empty = document.createElement("p");
    empty.textContent = "No tool calls recorded for this turn.";
    sequence.append(empty);
  }

  const definitions = modelEvents.find(({detail}) => Array.isArray(detail.payload?.tools))?.detail.payload.tools;
  const configuredTools = runtimeInfo?.tools;
  const tools = definitions ?? configuredTools?.filter(({providers}) => !providers || providers.includes(mode));
  if (tools) {
    const inventory = section(definitions ? "Tools offered to the model" : "Configured tools",
      tools.length ? null : "No tools listed for this mode.");
    for (const tool of tools) {
      const name = tool.function?.name ?? tool.name;
      if (name) card(inventory, `inventory:${name}`, name, null, [{heading: "Definition", payload: tool}]);
    }
  }

  agentActivity.replaceChildren(fragment);
  agentView.scrollTop = scrollTop;
  focusedSummary?.focus({preventScroll: true});
}

function renderTraceTurnTabs(turnNumbers) {
  const snapshot = `${activeTraceTurn}/${turnNumbers.join(",")}`;
  if (snapshot === traceTabSnapshot) return;
  traceTabSnapshot = snapshot;
  const focused = traceTurnTabs.contains(document.activeElement);
  const fragment = document.createDocumentFragment();
  let selectedTab;
  for (const turn of [null, ...turnNumbers]) {
    const selected = turn === activeTraceTurn;
    const tab = document.createElement("button");
    tab.type = "button";
    tab.id = turn === null ? "trace-history-tab" : `trace-turn-${turn}-tab`;
    tab.textContent = turn === null ? "History" : `Turn ${turn}`;
    tab.dataset.turn = turn ?? "";
    tab.tabIndex = selected ? 0 : -1;
    tab.setAttribute("role", "tab");
    tab.setAttribute("aria-selected", String(selected));
    tab.setAttribute("aria-controls", "trace-turn-view");
    fragment.append(tab);
    if (selected) selectedTab = tab;
  }
  traceTurnTabs.replaceChildren(fragment);
  traceTurnView.setAttribute("aria-labelledby", selectedTab.id);
  if (focused) selectedTab.focus({preventScroll: true});
  const tabBounds = selectedTab.getBoundingClientRect();
  const listBounds = traceTurnTabs.getBoundingClientRect();
  if (tabBounds.left < listBounds.left) traceTurnTabs.scrollLeft += tabBounds.left - listBounds.left;
  else if (tabBounds.right > listBounds.right) traceTurnTabs.scrollLeft += tabBounds.right - listBounds.right;
}

function renderTraceTurn() {
  const turnNumbers = (expectedTraceTurn !== undefined && !tracedTurnNumbers.includes(expectedTraceTurn)
    ? [...tracedTurnNumbers, expectedTraceTurn].sort((left, right) => left - right)
    : tracedTurnNumbers).slice(-traceTurnLimit);
  if (activeTraceTurn !== null && !turnNumbers.includes(activeTraceTurn)) {
    activeTraceTurn = turnNumbers.at(-1) ?? null;
  }
  renderTraceTurnTabs(turnNumbers);
  const scope = traceScope();
  const loading = loadedTraceScope !== scope;
  const events = loading ? [] : scopedTraceEvents;
  const changedTurn = displayedTraceTurn !== activeTraceTurn;
  const snapshot = JSON.stringify(events);
  if (!traceStatus.classList.contains("error")) {
    traceStatus.textContent = loading ? "Loading…" : `${events.length} ${events.length === 1 ? "event" : "events"} · Recording`;
    traceEmpty.textContent = loading ? "Loading events…" : activeTraceTurn === null
      ? "No history events recorded yet." : "No events recorded for this turn yet.";
    agentEmpty.textContent = activeTraceTurn === null ? "Select a turn to see agent activity."
      : loading ? "Loading agent activity…" : "No agent activity recorded for this turn.";
  }
  if (!changedTurn && snapshot === traceSnapshot) return;
  displayedTraceTurn = activeTraceTurn;
  traceSnapshot = snapshot;
  traceEvents = events.map((event) => ({...event, component: componentLabels.get(event.component) ?? event.component}))
    .sort((left, right) => left.at - right.at);
  if (changedTurn) {
    selectedTrace = undefined;
    renderTraceDetail();
  } else if (selectedTrace) {
    const selected = JSON.stringify(selectedTrace);
    selectedTrace = traceEvents.find((event) => JSON.stringify(event) === selected);
    renderTraceDetail();
  }
  if (traceMode === "agent") renderAgentActivity(changedTurn);
  else renderTrace(changedTurn);
}

function selectTraceTurn(turn) {
  activeTraceTurn = turn;
  renderTraceTurn();
  refreshTrace();
}

function selectTraceTab(tab) {
  traceMode = tab.dataset.view;
  for (const traceTab of traceTabs) {
    traceTab.setAttribute("aria-selected", String(traceTab === tab));
    traceTab.tabIndex = traceTab === tab ? 0 : -1;
  }
  const agent = traceMode === "agent";
  const workspace = traceMode === "workspace";
  const capabilities = traceMode === "capabilities";
  const database = traceMode === "database";
  traceView.hidden = agent || workspace || capabilities || database;
  traceDetailsSection.hidden = traceView.hidden;
  agentView.hidden = !agent;
  workspaceView.hidden = !workspace;
  capabilitiesView.hidden = !capabilities;
  databaseView.hidden = !database;
  if (!database) cancelExplorerRead();
  if (workspace) {
    refreshWorkspace();
    return;
  }
  cancelWorkspacePoll();
  if (database) {
    openExplorer();
    return;
  }
  if (capabilities) return;
  if (agent) {
    renderAgentActivity();
    return;
  }
  traceView.setAttribute("aria-labelledby", tab.id);
  traceTimeLabel.textContent = traceMode === "timeline" ? "Elapsed" : "Local time";
  renderTrace();
}

function traceScope() {
  return activeTraceTurn === undefined ? "latest" : activeTraceTurn === null ? "history" : String(activeTraceTurn);
}

function refreshTrace() {
  const scope = traceScope();
  if (traceRequest?.scope === scope) return traceRequest.promise;
  traceRequest?.controller.abort();
  const controller = new AbortController();
  const request = {scope, controller};
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]);
  traceRequest = request;
  request.promise = call(`api/trace?turn=${scope}`, {cache: "no-store", signal})
    .then(({events, turns}) => {
      if (traceRequest !== request) return;
      tracedTurnNumbers = turns.map(({turnNumber}) => turnNumber).sort((left, right) => left - right);
      if (tracedTurnNumbers.includes(expectedTraceTurn)) expectedTraceTurn = undefined;
      const turn = scope === "latest" ? tracedTurnNumbers.at(-1) : Number(scope);
      loadedTraceScope = scope === "latest" && turn !== undefined ? String(turn) : scope;
      scopedTraceEvents = scope === "history" ? events : turns.find(({turnNumber}) => turnNumber === turn)?.events ?? [];
      traceStatus.classList.remove("error");
      renderTraceTurn();
    })
    .catch(() => {
      if (traceRequest !== request) return;
      traceStatus.textContent = "Connection lost · Retrying";
      traceStatus.classList.add("error");
      traceEmpty.textContent = "Waiting for the trace endpoint…";
      if (activeTraceTurn !== null) agentEmpty.textContent = "Waiting for the trace endpoint…";
    })
    .finally(() => {
      if (traceRequest === request) traceRequest = null;
    });
  return request.promise;
}

async function pollTrace() {
  await refreshTrace();
  setTimeout(pollTrace, busy ? 200 : 1000);
}

traceTurnTabs.addEventListener("click", (event) => {
  const tab = event.target.closest("[data-turn]");
  if (tab) selectTraceTurn(tab.dataset.turn ? Number(tab.dataset.turn) : null);
});
traceTurnTabs.addEventListener("keydown", (event) => {
  if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
  const tabs = [...traceTurnTabs.children];
  const index = tabs.indexOf(event.target);
  if (index < 0) return;
  event.preventDefault();
  const direction = event.key === "ArrowLeft" ? -1 : 1;
  const next = event.key === "Home" ? tabs[0] : event.key === "End" ? tabs.at(-1)
    : tabs[(index + direction + tabs.length) % tabs.length];
  selectTraceTurn(next.dataset.turn ? Number(next.dataset.turn) : null);
});

function bindViewTabs(tabs, select) {
  for (const [index, tab] of tabs.entries()) {
    tab.addEventListener("click", () => select(tab));
    tab.addEventListener("keydown", (event) => {
      if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
      event.preventDefault();
      const direction = event.key === "ArrowLeft" ? -1 : 1;
      const next = event.key === "Home" ? tabs[0]
        : event.key === "End" ? tabs.at(-1)
          : tabs[(index + direction + tabs.length) % tabs.length];
      select(next);
      next.focus();
    });
  }
}

bindViewTabs(traceTabs, selectTraceTab);
const capabilityTabs = [...capabilitiesView.querySelectorAll(".capability-tabs [role=tab]")];
bindViewTabs(capabilityTabs, (tab) => {
  for (const candidate of capabilityTabs) {
    const active = candidate === tab;
    candidate.setAttribute("aria-selected", String(active));
    candidate.tabIndex = active ? 0 : -1;
    document.getElementById(candidate.getAttribute("aria-controls")).hidden = !active;
  }
});
reload.addEventListener("click", async () => {
  selectTraceTurn(null);
  await load();
  refreshTrace();
});
loadOlder.addEventListener("click", loadEarlierTurns);
runtime.addEventListener("change", updateRuntime);
provider.addEventListener("change", () => {
  selectedProvider = provider.value;
  updateProvider();
});
load();
pollTrace();
