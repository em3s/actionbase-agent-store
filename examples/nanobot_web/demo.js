const form = document.querySelector("#composer");
const message = document.querySelector("#message");
const messages = document.querySelector("#messages");
const member = document.querySelector("#member");
const send = document.querySelector("#send");
const reload = document.querySelector("#reload");
const status = document.querySelector("#status");
const runtime = document.querySelector("#runtime");
const provider = document.querySelector("#provider");
const title = document.querySelector("#title");
const intro = document.querySelector("#intro");
const runtimeNote = document.querySelector("#runtime-note");
const openAIButton = document.querySelector("#openai-settings-button");
const openAIDialog = document.querySelector("#openai-settings");
const openAIForm = document.querySelector("#openai-form");
const openAIHelp = document.querySelector("#openai-help");
const openAIUrl = document.querySelector("#openai-url");
const openAIModel = document.querySelector("#openai-model");
const openAIKey = document.querySelector("#openai-key");
const loopbackHosts = new Set(["localhost", "127.0.0.1", "[::1]"]);
const canEnterOpenAIKey = window.isSecureContext && (
  location.protocol === "https:" || loopbackHosts.has(location.hostname)
);
const nanobotIntro = intro.textContent;
let throughTurn = null;
let busy = false;
let runtimeLabels = new Map([["nanobot", "nanobot"]]);
let runtimeLiveEnabled = new Set();
let providerModes = [{id: "demo", label: "Demo", enabled: true}];
let defaultProvider = "demo";
let selectedProvider;
let openAIDefaults;
let openAISettings;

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
const timeFormat = new Intl.DateTimeFormat("en-GB", {timeStyle: "medium"});
const pipelineComponents = new Set(["Kafka", "Redis", "Streaming worker", "SlateDB"]);
const componentLabels = new Map([
  ["Browser → Demo", "Client → Server"],
  ["Demo → Actionbase", "Server → Actionbase"],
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
let traceMode = "timeline";
let selectedTrace;
let traceRequest;

function setBusy(value) {
  busy = value;
  send.disabled = busy || throughTurn === null;
  runtime.disabled = busy || throughTurn === null;
  provider.disabled = busy || throughTurn === null;
  openAIButton.disabled = busy || !canEnterOpenAIKey;
  reload.disabled = busy;
  message.readOnly = busy;
}

function setStatus(text, error = false) {
  status.textContent = text;
  status.classList.toggle("error", error);
}

async function call(path, options) {
  const response = await fetch(path, options);
  const result = await response.json();
  if (!response.ok) {
    const error = new Error(result.error || "The demo request failed.");
    error.status = response.status;
    throw error;
  }
  return result;
}

function updateRuntime() {
  const name = runtimeLabels.get(runtime.value);
  title.textContent = `Chat with ${name}`;
  message.placeholder = `Tell ${name} something to remember…`;
  renderProviders();
}

function updateProvider() {
  const demo = provider.value === "demo";
  intro.textContent = demo && runtime.value === "nanobot"
    ? nanobotIntro : "This runtime reads the shared Agent Store history before each reply.";
  runtimeNote.textContent = demo ? "Local demo model" : (openAIDefaults ? "OpenAI API" : "Live API model");
  openAIButton.hidden = demo || !openAIDefaults || !canEnterOpenAIKey;
}

function renderProviders() {
  const selected = selectedProvider ?? defaultProvider;
  const options = providerModes.map(({id, label, enabled}) => {
    const liveAvailable = !openAIDefaults || canEnterOpenAIKey || openAIDefaults.configured;
    const available = enabled && (id !== "live" || (liveAvailable && runtimeLiveEnabled.has(runtime.value)));
    let text = id === "live" && openAIDefaults ? "OpenAI API" : label;
    if (enabled && id === "live" && !liveAvailable) text = `${text} (HTTPS or localhost required)`;
    else if (!enabled) text = `${text} (setup required)`;
    else if (!available) text = `${text} (unsupported by runtime)`;
    const option = new Option(text, id);
    option.disabled = !available;
    return option;
  });
  provider.replaceChildren(...options);
  provider.value = options.some((option) => option.value === selected && !option.disabled) ? selected : "demo";
  updateProvider();
}

function openAISettingsDialog() {
  if (!canEnterOpenAIKey || !openAIDefaults || busy) return;
  const settings = openAISettings ?? openAIDefaults;
  openAIUrl.value = settings.apiBase;
  openAIModel.value = settings.model;
  openAIKey.value = settings.apiKey ?? "";
  openAIUrl.setCustomValidity("");
  openAIKey.setCustomValidity("");
  openAIHelp.textContent = openAIDefaults.configured
    ? "Leave the fields at their defaults to use the server configuration. Personal keys clear when you reload."
    : "Enter an API key to use OpenAI. The key clears when you reload.";
  openAIDialog.showModal();
  openAIKey.focus();
}

function saveOpenAISettings(event) {
  event.preventDefault();
  const settings = {apiBase: openAIUrl.value.trim(), model: openAIModel.value.trim(), apiKey: openAIKey.value.trim()};
  const url = URL.parse(settings.apiBase);
  const secureEndpoint = url?.protocol === "https:" || (url?.protocol === "http:" && loopbackHosts.has(url.hostname));
  if (!secureEndpoint || url.username || url.password || url.search || url.hash) {
    openAIUrl.setCustomValidity("Use an HTTPS URL or a local HTTP endpoint without credentials, a query, or a fragment.");
    openAIUrl.reportValidity();
    return;
  }
  const changed = settings.apiBase !== openAIDefaults.apiBase || settings.model !== openAIDefaults.model;
  if (!settings.apiKey && (changed || !openAIDefaults.configured)) {
    openAIKey.setCustomValidity("Enter an API key to apply these settings.");
    openAIKey.reportValidity();
    return;
  }
  openAISettings = settings.apiKey ? settings : undefined;
  openAIDialog.close();
}

function renderRuntimes(runtimes) {
  const selected = runtime.value;
  runtimeLabels = new Map(runtimes.map(({id, label}) => [id, label]));
  runtimeLiveEnabled = new Set(runtimes.filter(({liveEnabled}) => liveEnabled).map(({id}) => id));
  runtime.replaceChildren(...runtimes.map(({id, label, enabled}) => {
    const option = new Option(enabled ? label : `${label} (setup required)`, id);
    option.disabled = !enabled;
    return option;
  }));
  runtime.value = runtimes.some(({id, enabled}) => id === selected && enabled)
    ? selected : "nanobot";
  updateRuntime();
}

function render(turns) {
  const history = document.createDocumentFragment();
  for (const turn of turns) {
    const id = turn.payload.runtime ?? "nanobot";
    const label = id === "nanobot" ? "Nanobot" : runtimeLabels.get(id) ?? "Agent";
    for (const row of turn.payload.messages) {
      const bubble = document.createElement("article");
      bubble.className = row.role === "user" ? "message user" : "message";
      const author = document.createElement("span");
      author.className = "message-author";
      author.textContent = row.role === "user" ? "You" : label;
      const body = document.createElement("p");
      body.className = "message-body";
      body.textContent = row.content;
      bubble.append(author, body);
      history.append(bubble);
    }
  }
  if (!turns.length) {
    const empty = document.createElement("p");
    empty.className = "empty";
    empty.textContent = "No turns yet. Send your first message below.";
    history.append(empty);
  }
  messages.replaceChildren(history);
  messages.scrollTop = messages.scrollHeight;
}

async function refresh() {
  setStatus("Reading history…");
  const attempts = 8;
  let state;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      state = await call("/api/state");
      break;
    } catch (error) {
      if (error.status !== 503 || attempt === attempts) throw error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  throughTurn = state.throughTurn;
  member.textContent = `Member ${state.memberId}`;
  providerModes = state.providerModes ?? providerModes;
  openAIDefaults = state.openai;
  defaultProvider = canEnterOpenAIKey ? state.defaultProvider ?? "demo" : "demo";
  renderRuntimes(state.runtimes);
  render(state.turns);
  const count = state.turns.length;
  setStatus(count === 1 ? "1 turn from Agent Store." : `${count} turns from Agent Store.`);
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
  const text = message.value.trim();
  if (busy || throughTurn === null || !text) return;
  const request = {message: text, throughTurn, runtime: runtime.value, provider: provider.value};
  if (request.provider === "live" && openAIDefaults) {
    if (canEnterOpenAIKey && openAISettings) {
      request.openai = openAISettings;
    } else if (!openAIDefaults.configured) {
      openAISettingsDialog();
      return;
    }
  }
  setBusy(true);
  expectedTraceTurn = throughTurn + 1;
  activeTraceTurn = expectedTraceTurn;
  renderTraceTurn();
  refreshTrace();
  setStatus(`Running ${runtimeLabels.get(runtime.value)}…`);
  let accepted = false;
  try {
    const result = await call("/api/turns", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(request),
    });
    accepted = true;
    throughTurn = result.throughTurn;
    message.value = "";
    await refresh();
  } catch (error) {
    if (!accepted) {
      expectedTraceTurn = undefined;
      renderTraceTurn();
    }
    setStatus(accepted ? "Turn accepted. Reload history to see it." : error.message, true);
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
  return pipelineComponents.has(component) || (component === "Actionbase" && action === "merge");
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
  renderTrace(changedTurn);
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
  request.promise = call(`/api/trace?turn=${scope}`, {cache: "no-store", signal})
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

for (const [index, tab] of traceTabs.entries()) {
  tab.addEventListener("click", () => selectTraceTab(tab));
  tab.addEventListener("keydown", (event) => {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const next = event.key === "Home" ? traceTabs[0]
      : event.key === "End" ? traceTabs.at(-1) : traceTabs[1 - index];
    selectTraceTab(next);
    next.focus();
  });
}
reload.addEventListener("click", async () => {
  selectTraceTurn(null);
  await load();
  refreshTrace();
});
runtime.addEventListener("change", updateRuntime);
provider.addEventListener("change", () => {
  selectedProvider = provider.value;
  updateProvider();
});
openAIButton.addEventListener("click", openAISettingsDialog);
openAIForm.addEventListener("submit", saveOpenAISettings);
openAIForm.addEventListener("input", () => {
  openAIUrl.setCustomValidity("");
  openAIKey.setCustomValidity("");
});
document.querySelector("#openai-cancel").addEventListener("click", () => openAIDialog.close());
document.querySelector("#openai-reset").addEventListener("click", () => {
  openAISettings = undefined;
  openAIDialog.close();
});
openAIDialog.addEventListener("close", () => { openAIKey.value = ""; });
load();
pollTrace();
