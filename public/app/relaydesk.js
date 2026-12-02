/**
 * RelayDesk (/app): zero-server incident & field dispatch board.
 * Dispatch Desk = peer-a (/app), Field Agent = peer-b (/app?as=field).
 * Board state is an LWW CRDT op log (../lib/crdt-log.js) saved in IndexedDB and
 * synced directly between browsers over RTCDataChannel (../lib/peer-link.js).
 */
import {
  appendOperation,
  computeDeltaOps,
  computeLogDigest,
  computeVectorClock,
  createCrdtState,
  mergeCrdtStates,
  validateRoomId,
} from "../lib/crdt-log.js";
import {
  OUTAGE_SCENARIO,
  cleanText,
  groupTasksByLane,
  laneCounts,
  makeTaskId,
  normalizeRole,
  peerShortLabel,
  relayOps,
} from "../lib/relay-desk.js";
import { renderRelayBoard } from "../lib/relay-board-view.js";
import { PeerLink } from "../lib/peer-link.js";

const DB_NAME = "relaydesk_db";
const STORE = "boards";

const params = new URLSearchParams(window.location.search);
const isField = params.get("as") === "field";
const localPeerId = isField ? "peer-b" : "peer-a";
const remotePeerId = isField ? "peer-a" : "peer-b";
const isFramed = window.self !== window.top;
const isPreview = isField && params.get("embed") === "1" && isFramed;

if (isPreview) {
  document.documentElement.classList.add("is-preview");
} else if (isFramed || params.get("embed") === "1") {
  document.documentElement.classList.add("is-embed");
}
document.documentElement.classList.add(isField ? "is-field" : "is-desk");

const roomCheck = validateRoomId(params.get("room") || "");
const roomId = roomCheck.ok
  ? roomCheck.roomId
  : `desk-${(crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2)).replace(/-/g, "").slice(0, 8)}`;
if (!roomCheck.ok && !isField) {
  const next = new URL(window.location.href);
  next.searchParams.set("room", roomId);
  window.history.replaceState({}, "", next.toString());
}

/**
 * @template {HTMLElement} T
 * @param {string} id
 * @returns {T | null}
 */
function byId(id) {
  return /** @type {T | null} */ (document.getElementById(id));
}

const ui = {
  roleName: byId("rd-role-name"),
  roomCode: byId("rd-room-code"),
  linkPill: byId("rd-link-pill"),
  syncPill: byId("rd-sync-pill"),
  offlineToggle: /** @type {HTMLButtonElement | null} */ (byId("rd-offline-toggle")),
  openTab: /** @type {HTMLAnchorElement | null} */ (byId("rd-open-tab")),
  copyLink: /** @type {HTMLButtonElement | null} */ (byId("rd-copy-link")),
  banner: byId("rd-banner"),
  bannerText: byId("rd-banner-text"),
  bannerList: byId("rd-banner-list"),
  bannerClose: /** @type {HTMLButtonElement | null} */ (byId("rd-banner-close")),
  boardHeading: byId("rd-board-heading"),
  loadScenario: /** @type {HTMLButtonElement | null} */ (byId("rd-load-scenario")),
  newTask: /** @type {HTMLFormElement | null} */ (byId("rd-new-task")),
  taskTitle: /** @type {HTMLInputElement | null} */ (byId("rd-task-title")),
  taskRole: /** @type {HTMLSelectElement | null} */ (byId("rd-task-role")),
  announcer: byId("rd-announcer"),
  board: byId("rd-board"),
  boardFoot: byId("rd-board-foot"),
  preview: byId("rd-preview"),
  previewWrap: byId("rd-preview-wrap"),
  previewToggle: /** @type {HTMLButtonElement | null} */ (byId("rd-preview-toggle")),
};

/** @type {import("../lib/crdt-log.d.ts").CrdtState} */
let state = createCrdtState();
let digest = computeLogDigest(state);
/** @type {string | null} */
let remoteDigest = null;
let offline = false;
let unsentLocalChanges = 0;
/** @type {Set<string>} */
const offlineTouched = new Set();
/** @type {{ sent: number, received: number, conflicts: Set<string>, first: boolean } | null} */
let reconnectReport = null;
let hasConnectedBefore = false;
/** @type {string | null} */
let openNoteTaskId = null;
/** @type {Map<string, string>} */
const noteDrafts = new Map();
/** @type {Set<string>} */
const flashTaskIds = new Set();
/** @type {Promise<IDBDatabase> | null} */
let dbPromise = null;

/** @param {import("../lib/crdt-log.d.ts").CrdtState} next */
function setState(next) {
  state = next;
  digest = computeLogDigest(state);
}

function shortDigest(hex = digest) {
  return hex ? hex.slice(0, 8) : "—";
}

// ---------------- IndexedDB ----------------

/** @returns {Promise<IDBDatabase>} */
function openDb() {
  if (dbPromise) return dbPromise;
  dbPromise = new Promise((resolve, reject) => {
    if (!("indexedDB" in window)) {
      reject(new Error("IndexedDB unavailable"));
      return;
    }
    const req = window.indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      if (!req.result.objectStoreNames.contains(STORE)) {
        req.result.createObjectStore(STORE, { keyPath: "key" });
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error || new Error("IndexedDB open failed"));
  });
  dbPromise.catch(() => {
    dbPromise = null;
  });
  return dbPromise;
}

const storageKey = `${roomId}::${localPeerId}`;

async function loadBoard() {
  try {
    const db = await openDb();
    /** @type {{ state?: import("../lib/crdt-log.d.ts").CrdtState } | undefined} */
    const record = await new Promise((resolve, reject) => {
      const req = db.transaction(STORE, "readonly").objectStore(STORE).get(storageKey);
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
    if (record && record.state && Array.isArray(record.state.ops)) {
      setState(mergeCrdtStates(createCrdtState(), record.state));
    }
  } catch {
    // memory-only fallback
  }
}

async function saveBoard() {
  try {
    const db = await openDb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE, "readwrite");
      tx.objectStore(STORE).put({ key: storageKey, roomId, peerId: localPeerId, digest, state, updatedAt: Date.now() });
      tx.oncomplete = () => resolve(undefined);
      tx.onerror = () => reject(tx.error);
    });
  } catch {
    // memory-only fallback
  }
}

// ---------------- Peer link + sync protocol ----------------

const link = new PeerLink({
  roomId,
  localPeerId,
  remotePeerId,
  initiator: !isField,
  channelLabel: "relaydesk",
  onFrame: (frame) => {
    void handleFrame(frame);
  },
  onState: (linkState) => {
    if (linkState === "open") {
      if (hasConnectedBefore || unsentLocalChanges > 0) {
        reconnectReport = { sent: unsentLocalChanges, received: 0, conflicts: new Set(), first: !hasConnectedBefore };
      }
      hasConnectedBefore = true;
      remoteDigest = null;
      link.send({ kind: "crdt:hello", peerId: localPeerId, vectorClock: computeVectorClock(state), digest });
    } else {
      remoteDigest = null;
    }
    renderStatus();
  },
});

/** @param {Record<string, unknown>} [extra] */
function sendAck(extra = {}) {
  link.send({ kind: "crdt:ack", peerId: localPeerId, digest, clock: state.clock, ...extra });
}

/**
 * @param {import("../lib/crdt-log.d.ts").CrdtTaskView | undefined} task
 */
function describeOutcome(task) {
  if (!task) return "not found";
  if (task.removed) return "Removed";
  if (task.status === "completed") return `Done (${peerShortLabel(task.assignee)})`;
  if (task.status === "claimed") return `Claimed by ${peerShortLabel(task.assignee)}`;
  return "Queued";
}

function checkSettled() {
  if (!reconnectReport || !link.isOpen || !remoteDigest || remoteDigest !== digest) return;
  const report = reconnectReport;
  reconnectReport = null;
  unsentLocalChanges = 0;
  /** @type {string[]} */
  const lines = [];
  for (const taskId of report.conflicts) {
    const task = state.tasks[taskId];
    const title = task ? task.title : taskId;
    lines.push(
      `“${title}” changed on both sides while offline → kept: ${describeOutcome(task)} (last writer wins by Lamport clock, then peer ID).`
    );
  }
  offlineTouched.clear();
  if (report.sent === 0 && report.received === 0 && lines.length === 0) {
    showBanner(`Reconnected to ${peerShortLabel(remotePeerId)}. Boards already match ✓`, []);
  } else {
    const lead = report.first ? `Connected to ${peerShortLabel(remotePeerId)}` : "Back online";
    showBanner(
      `${lead} · sent ${report.sent} and received ${report.received} change${report.received === 1 ? "" : "s"} · boards match ✓ (${shortDigest()})`,
      lines
    );
  }
}

/** @param {Record<string, any>} msg */
async function handleFrame(msg) {
  if (msg.kind === "crdt:hello") {
    if (typeof msg.digest === "string") remoteDigest = msg.digest;
    const delta = computeDeltaOps(state, msg.vectorClock && typeof msg.vectorClock === "object" ? msg.vectorClock : {});
    if (delta.ops.length > 0) {
      link.send({ kind: "crdt:delta", peerId: localPeerId, ops: delta.ops, clock: state.clock, digest });
    } else {
      sendAck();
    }
    renderStatus();
    checkSettled();
    return;
  }

  if (msg.kind === "crdt:delta" && Array.isArray(msg.ops)) {
    for (const op of msg.ops) {
      const taskId = op && op.payload && typeof op.payload.taskId === "string" ? op.payload.taskId : null;
      if (!taskId) continue;
      flashTaskIds.add(taskId);
      if (reconnectReport && offlineTouched.has(taskId)) reconnectReport.conflicts.add(taskId);
    }
    if (reconnectReport) reconnectReport.received += msg.ops.length;
    setState(mergeCrdtStates(state, { version: 1, clock: typeof msg.clock === "number" ? msg.clock : 0, ops: msg.ops, tasks: {} }));
    await saveBoard();
    sendAck();
    render();
    checkSettled();
    return;
  }

  if (msg.kind === "crdt:op" && msg.op && typeof msg.op === "object") {
    const taskId = msg.op.payload && typeof msg.op.payload.taskId === "string" ? msg.op.payload.taskId : null;
    if (taskId) flashTaskIds.add(taskId);
    setState(mergeCrdtStates(state, { version: 1, clock: 0, ops: [msg.op], tasks: {} }));
    await saveBoard();
    sendAck();
    render();
    announceRemote(msg.op);
    return;
  }

  if (msg.kind === "crdt:ack") {
    if (typeof msg.digest === "string") remoteDigest = msg.digest;
    renderStatus();
    checkSettled();
  }
}

/** @param {{ op?: string, payload?: Record<string, unknown> }} op */
function announceRemote(op) {
  if (!ui.announcer) return;
  const taskId = op.payload && typeof op.payload.taskId === "string" ? op.payload.taskId : "";
  const task = taskId ? state.tasks[taskId] : undefined;
  const who = peerShortLabel(remotePeerId);
  const title = task ? task.title : "a task";
  const verb =
    op.op === "enqueue" ? "added" : op.op === "claim" ? "claimed" : op.op === "note" ? "added a note to" : op.op === "complete" ? "completed" : op.op === "remove" ? "removed" : "changed";
  ui.announcer.textContent = `${who} ${verb} ${title}.`;
}

/**
 * Append a local op, save it, and send it to the other peer if connected.
 * @param {import("../lib/relay-desk.d.ts").RelayOpInput} input
 */
async function emit(input) {
  const id = `${localPeerId}-${Date.now().toString(36)}-${(crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36)).slice(0, 6)}`;
  setState(appendOperation(state, { id, peerId: localPeerId, lamport: state.clock + 1, op: input.op, payload: input.payload }));
  await saveBoard();
  const appended = state.ops.find((op) => op.id === id);
  const sent = appended ? link.send({ kind: "crdt:op", peerId: localPeerId, op: appended, digest, clock: state.clock }) : false;
  if (!sent) {
    unsentLocalChanges += 1;
    if (typeof input.payload.taskId === "string") offlineTouched.add(input.payload.taskId);
  }
  render();
}

// ---------------- Rendering ----------------

/**
 * @param {HTMLElement | null} node
 * @param {string} text
 * @param {"ok" | "wait" | "warn" | "neutral"} tone
 */
function setPill(node, text, tone) {
  if (!node) return;
  node.textContent = text;
  node.className = `rd-pill is-${tone}`;
}

function renderStatus() {
  const other = peerShortLabel(remotePeerId);
  if (offline) {
    setPill(ui.linkPill, "Wi-Fi Offline", "warn");
  } else if (link.state === "open") {
    setPill(ui.linkPill, `Live P2P with ${other}`, "ok");
  } else {
    setPill(ui.linkPill, `Waiting for ${other}…`, "wait");
  }

  if (link.state === "open") {
    if (remoteDigest && remoteDigest === digest) {
      setPill(ui.syncPill, "Boards match ✓", "ok");
    } else {
      setPill(ui.syncPill, "Syncing…", "wait");
    }
  } else if (unsentLocalChanges > 0) {
    setPill(
      ui.syncPill,
      `${unsentLocalChanges} change${unsentLocalChanges === 1 ? "" : "s"} saved locally · merges on reconnect`,
      "warn"
    );
  } else {
    setPill(ui.syncPill, "Saved on this device", "neutral");
  }

  if (ui.offlineToggle) {
    ui.offlineToggle.setAttribute("aria-checked", String(offline));
  }
}

function render() {
  if (ui.board) {
    const board = renderRelayBoard(ui.board, state, {
      localPeerId,
      onAction: handleCardAction,
      openNoteTaskId,
      noteDrafts,
      showMeta: false,
      removeLabel: "Remove",
      flashTaskIds,
      onToggleNote: (taskId) => {
        openNoteTaskId = taskId;
        render();
      },
    });
    flashTaskIds.clear();
    const counts = laneCounts(board);
    if (ui.boardFoot) {
      ui.boardFoot.textContent = `${counts.queued} queued · ${counts.claimed} in progress · ${counts.done} done · ${counts.tombstones} removed · ${state.ops.length} changes saved in this browser (IndexedDB)`;
    }
  }
  renderStatus();
}

/**
 * @param {"claim" | "note" | "complete" | "remove"} action
 * @param {import("../lib/crdt-log.d.ts").CrdtTaskView} task
 * @param {string} [noteText]
 */
function handleCardAction(action, task, noteText) {
  if (action === "claim") {
    void emit(relayOps.claim(task.taskId, localPeerId));
  } else if (action === "note") {
    const text = cleanText(noteText);
    if (!text) return;
    openNoteTaskId = null;
    void emit(relayOps.note(task.taskId, text));
  } else if (action === "complete") {
    void emit(relayOps.complete(task.taskId, task.assignee || localPeerId));
  } else if (action === "remove") {
    if (openNoteTaskId === task.taskId) openNoteTaskId = null;
    void emit(relayOps.remove(task.taskId));
  }
}

/**
 * @param {string} text
 * @param {string[]} lines
 */
function showBanner(text, lines) {
  if (!ui.banner || !ui.bannerText || !ui.bannerList) return;
  ui.bannerText.textContent = text;
  const items = document.createDocumentFragment();
  for (const line of lines) {
    const li = document.createElement("li");
    li.textContent = line;
    items.appendChild(li);
  }
  ui.bannerList.replaceChildren(items);
  ui.banner.hidden = false;
}

// ---------------- Field Agent preview (Dispatch Desk only) ----------------

function fieldUrl(embed = false) {
  const url = new URL("/app", window.location.origin);
  url.searchParams.set("as", "field");
  url.searchParams.set("room", roomId);
  if (embed) url.searchParams.set("embed", "1");
  return url;
}

/** @returns {HTMLIFrameElement | null} */
function previewFrame() {
  return /** @type {HTMLIFrameElement | null} */ (document.getElementById("rd-preview-frame"));
}

function mountPreview() {
  if (!ui.previewWrap || isField) return;
  const iframe = document.createElement("iframe");
  iframe.id = "rd-preview-frame";
  iframe.className = "rd-preview-frame";
  iframe.setAttribute("sandbox", "allow-scripts allow-same-origin allow-forms");
  iframe.title = "Field Agent live preview";
  iframe.src = fieldUrl(true).toString();
  ui.previewWrap.replaceChildren(iframe);
  if (ui.previewToggle) ui.previewToggle.textContent = "Hide preview";
}

/** @param {string} message */
function unmountPreview(message) {
  if (!ui.previewWrap) return;
  const box = document.createElement("div");
  box.className = "rd-preview-empty";
  const p = document.createElement("p");
  p.textContent = message;
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "rd-btn";
  btn.textContent = "Show live preview";
  btn.addEventListener("click", () => mountPreview());
  box.appendChild(p);
  box.appendChild(btn);
  ui.previewWrap.replaceChildren(box);
  if (ui.previewToggle) ui.previewToggle.textContent = "Show preview";
}

function listenForPreviewHeight() {
  window.addEventListener("message", (event) => {
    if (event.origin !== window.location.origin) return;
    const iframe = previewFrame();
    if (!iframe || event.source !== iframe.contentWindow) return;
    const data = event.data;
    if (!data || data.type !== "relaydesk:height" || typeof data.height !== "number") return;
    iframe.style.height = `${Math.min(1600, Math.max(380, Math.round(data.height)))}px`;
  });
}

/**
 * Post content height to the parent frame: the Dispatch Desk (preview) or an
 * embedding page such as aifoc.us (aifocus:lab-height).
 */
function setupHeightBridge() {
  if (!isFramed) return;
  const type = isPreview ? "relaydesk:height" : "aifocus:lab-height";
  const targetOrigin = isPreview ? window.location.origin : "*";
  let last = 0;
  let scheduled = false;
  const post = () => {
    scheduled = false;
    const height = Math.ceil(document.body ? document.body.scrollHeight : 0);
    if (height <= 0 || Math.abs(height - last) < 2) return;
    last = height;
    window.parent.postMessage({ type, height }, targetOrigin);
  };
  const schedule = () => {
    if (scheduled) return;
    scheduled = true;
    window.requestAnimationFrame(post);
  };
  if (typeof ResizeObserver === "function" && document.body) {
    new ResizeObserver(schedule).observe(document.body);
  }
  window.addEventListener("load", schedule);
  schedule();
}

// ---------------- Events & boot ----------------

function bindEvents() {
  ui.offlineToggle?.addEventListener("click", () => {
    offline = !offline;
    if (offline) {
      link.stop();
      showBanner("Wi-Fi Offline: changes are saved on this device and merge when you turn it back off.", []);
    } else {
      link.start();
      if (ui.banner) ui.banner.hidden = true;
    }
    renderStatus();
  });

  ui.loadScenario?.addEventListener("click", async () => {
    if (ui.loadScenario) ui.loadScenario.disabled = true;
    try {
      for (const card of OUTAGE_SCENARIO) {
        const taskId = makeTaskId("outage");
        flashTaskIds.add(taskId);
        await emit(relayOps.enqueue(taskId, card.title, card.role));
      }
    } finally {
      if (ui.loadScenario) ui.loadScenario.disabled = false;
    }
  });

  ui.newTask?.addEventListener("submit", (event) => {
    event.preventDefault();
    const title = cleanText(ui.taskTitle ? ui.taskTitle.value : "");
    if (!title) return;
    const role = normalizeRole(ui.taskRole ? ui.taskRole.value : "triage");
    if (ui.taskTitle) ui.taskTitle.value = "";
    const taskId = makeTaskId("task");
    flashTaskIds.add(taskId);
    void emit(relayOps.enqueue(taskId, title, role));
  });

  ui.bannerClose?.addEventListener("click", () => {
    if (ui.banner) ui.banner.hidden = true;
  });

  if (ui.openTab) {
    ui.openTab.href = fieldUrl(false).toString();
    ui.openTab.addEventListener("click", () => {
      unmountPreview("Field Agent is open in another tab. The preview is paused so only one Field Agent is online.");
    });
  }

  ui.copyLink?.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(fieldUrl(false).toString());
      showBanner("Field Agent link copied. Open it on another device or browser, then hide the preview here.", []);
    } catch {
      showBanner(`Copy this Field Agent link: ${fieldUrl(false).toString()}`, []);
    }
  });

  ui.previewToggle?.addEventListener("click", () => {
    if (previewFrame()) {
      unmountPreview("Preview hidden. Field Agent changes made elsewhere still sync here.");
    } else {
      mountPreview();
    }
  });

  window.addEventListener("pagehide", () => {
    link.teardown();
  });
  window.addEventListener("pageshow", (event) => {
    if (event.persisted && !offline) link.start();
  });
}

async function boot() {
  if (ui.roleName) ui.roleName.textContent = peerShortLabel(localPeerId);
  if (ui.roomCode) ui.roomCode.textContent = roomId;
  if (ui.boardHeading) ui.boardHeading.textContent = isField ? "Field Agent Board" : "Dispatch Board";
  document.title = `${peerShortLabel(localPeerId)} · RelayDesk`;

  setupHeightBridge();
  listenForPreviewHeight();
  bindEvents();
  await loadBoard();
  render();

  if (isField && !roomCheck.ok) {
    showBanner("This Field Agent link has no room. Open it from the Dispatch Desk with “Open in Tab 2”.", []);
  }

  link.start();
  if (!isField) mountPreview();
}

void boot();
