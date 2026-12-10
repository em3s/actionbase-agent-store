const form = document.querySelector("#composer");
const message = document.querySelector("#message");
const messages = document.querySelector("#messages");
const member = document.querySelector("#member");
const send = document.querySelector("#send");
const reload = document.querySelector("#reload");
const status = document.querySelector("#status");
const runtime = document.querySelector("#runtime");
const title = document.querySelector("#title");
const intro = document.querySelector("#intro");
const runtimeNote = document.querySelector("#runtime-note");
const nanobotIntro = intro.textContent;
let throughTurn = null;
let busy = false;
let runtimeLabels = new Map([["nanobot", "nanobot"]]);

function setBusy(value) {
  busy = value;
  send.disabled = busy || throughTurn === null;
  runtime.disabled = busy || throughTurn === null;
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
  const builtIn = runtime.value === "nanobot";
  title.textContent = `Chat with ${name}`;
  intro.textContent = builtIn ? nanobotIntro : "This runtime reads the shared Agent Store history before each reply.";
  runtimeNote.textContent = builtIn ? "Local demo model" : "Configured runtime";
  message.placeholder = `Tell ${name} something to remember…`;
}

function renderRuntimes(runtimes) {
  const selected = runtime.value;
  runtimeLabels = new Map(runtimes.map(({id, label}) => [id, label]));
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

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const text = message.value.trim();
  if (busy || throughTurn === null || !text) return;
  setBusy(true);
  setStatus(`Running ${runtimeLabels.get(runtime.value)}…`);
  let accepted = false;
  try {
    const result = await call("/api/turns", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({message: text, throughTurn, runtime: runtime.value}),
    });
    accepted = true;
    throughTurn = result.throughTurn;
    message.value = "";
    await refresh();
  } catch (error) {
    setStatus(accepted ? "Turn accepted. Reload history to see it." : error.message, true);
  } finally {
    setBusy(false);
    message.focus();
  }
});

reload.addEventListener("click", load);
runtime.addEventListener("change", updateRuntime);
load();
