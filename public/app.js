import {
  appendOperation,
  computeLogDigest,
  createCrdtState,
  listActiveTasks,
  mergeCrdtStates,
  validateRoomId,
} from "/lib/crdt-log.js";
import { highlightElement } from "/lib/syntax-highlight.js";

const DB_NAME = "swarm_crdt_db";
const DB_VERSION = 1;
const STORE_LOGS = "peer_logs";
const STORE_TASKS = "task_entries";
const SIGNAL_POLL_MS = 350;

const params = new URLSearchParams(window.location.search);
const isEmbed = params.get("embed") === "1";
const initialPeer = params.get("peer") === "b" ? "peer-b" : "peer-a";
const autoConnect = params.get("autoconnect") === "1";

if (isEmbed) {
  document.documentElement.classList.add("is-embed");
}

const rawRoomParam = params.get("room") || "demo-room";
const initialRoomCheck = validateRoomId(rawRoomParam);
let currentRoomId = initialRoomCheck.ok ? initialRoomCheck.roomId : "demo-room";
const localPeerId = initialPeer;
const remotePeerId = localPeerId === "peer-a" ? "peer-b" : "peer-a";
const isPolitePeer = localPeerId > remotePeerId; // "peer-b" > "peer-a" -> Peer B is polite

/** @type {import("./lib/crdt-log.d.ts").CrdtState} */
let localState = createCrdtState();
let remoteReportedDigest = null;
let remoteReportedClock = 0;

/** @type {RTCPeerConnection | null} */
let peerConnection = null;
/** @type {RTCDataChannel | null} */
let dataChannel = null;
let makingOffer = false;
let ignoreOffer = false;
let isSettingRemoteAnswerPending = false;
/** @type {RTCIceCandidateInit[]} */
let pendingIceCandidates = [];
let signalPollTimer = null;
let afterSeq = 0;
let isSignalingActive = false;

let doHttpCalls = 0;
let dcTxFrames = 0;
let dcRxFrames = 0;

/** @type {(() => void) | null} */
let releaseCoordinatorLock = null;
let lockStatusText = "Unlocked";
let lockStatusMode = "neutral"; // "neutral" | "held" | "contended"

/** @type {string[]} */
const wireLines = [];

// DOM References
const el = {
  roomForm: document.getElementById("room-form"),
  roomInput: document.getElementById("room-input"),
  iceMode: document.getElementById("ice-mode"),
  btnTryConnect: document.getElementById("btn-try-connect"),
  btnTryConcurrent: document.getElementById("btn-try-concurrent"),
  btnTryLock: document.getElementById("btn-try-lock"),
  btnShareRoom: document.getElementById("btn-share-room"),
  shareRoomUrl: document.getElementById("share-room-url"),
  btnCopyRoomUrl: document.getElementById("btn-copy-room-url"),
  copyFeedback: document.getElementById("copy-feedback"),
  btnTest422: document.getElementById("btn-test-422"),
  btnCheckDo: document.getElementById("btn-check-do"),
  btnClearSignals: document.getElementById("btn-clear-signals"),
  doVerifyBadge: document.getElementById("do-verify-badge"),
  guardVerifyBadge: document.getElementById("guard-verify-badge"),
  pairedDigestMatch: document.getElementById("paired-digest-match"),
  peerKicker: document.getElementById("peer-kicker"),
  peerHeading: document.getElementById("peer-heading"),
  connStatus: document.getElementById("conn-status"),
  peerDigest: document.getElementById("peer-digest"),
  peerClock: document.getElementById("peer-clock"),
  peerOpsCount: document.getElementById("peer-ops-count"),
  lockBadge: document.getElementById("lock-badge"),
  idbCount: document.getElementById("idb-count"),
  dcStats: document.getElementById("dc-stats"),
  remoteDigest: document.getElementById("remote-digest"),
  btnConnect: document.getElementById("btn-connect"),
  btnDisconnect: document.getElementById("btn-disconnect"),
  btnAcquireLock: document.getElementById("btn-acquire-lock"),
  btnReleaseLock: document.getElementById("btn-release-lock"),
  btnSyncFull: document.getElementById("btn-sync-full"),
  btnClearIdb: document.getElementById("btn-clear-idb"),
  taskForm: document.getElementById("task-form"),
  taskTitle: document.getElementById("task-title"),
  taskRole: document.getElementById("task-role"),
  taskList: document.getElementById("task-list"),
  tombstoneSummary: document.getElementById("tombstone-summary"),
  btnMountPeerB: document.getElementById("btn-mount-peer-b"),
  btnUnmountPeerB: document.getElementById("btn-unmount-peer-b"),
  pairedNote: document.getElementById("paired-note"),
  peerBContainer: document.getElementById("peer-b-container"),
  wireLog: document.getElementById("wire-log"),
  wireMetrics: document.getElementById("wire-metrics"),
  btnClearWire: document.getElementById("btn-clear-wire"),
  crdtJsonView: document.getElementById("crdt-json-view"),
  storageLocksView: document.getElementById("storage-locks-view"),
  btnRefreshStorage: document.getElementById("btn-refresh-storage"),
  wireDetailsLive: document.getElementById("wire-details-live"),
  wireDetailsLocks: document.getElementById("wire-details-locks"),
  svgDoStatus: document.getElementById("svg-do-status"),
  svgP2pLink: document.getElementById("svg-p2p-link"),
  svgP2pState: document.getElementById("svg-p2p-state"),
};

function nowStamp() {
  return new Date().toISOString().slice(11, 23);
}

function logWire(channel, message) {
  const line = `[${nowStamp()}] [${localPeerId}] [${channel}] ${message}`;
  wireLines.push(line);
  if (wireLines.length > 160) {
    wireLines.shift();
  }
  if (el.wireLog) {
    highlightElement(el.wireLog, wireLines.join("\n"), "wire");
    el.wireLog.parentElement.scrollTop = el.wireLog.parentElement.scrollHeight;
  }
  updateWireMetrics();
}

function updateWireMetrics() {
  if (el.wireMetrics) {
    el.wireMetrics.textContent = `DO HTTP Calls: ${doHttpCalls} · RTCDataChannel Frames: ${
      dcTxFrames + dcRxFrames
    } (${dcTxFrames} tx / ${dcRxFrames} rx) · Server Task Payloads: 0`;
  }
  if (el.dcStats) {
    el.dcStats.textContent = `${dcTxFrames} tx / ${dcRxFrames} rx`;
  }
}

function shortHex(hex) {
  if (!hex || typeof hex !== "string") return "—";
  return `${hex.slice(0, 12)}…${hex.slice(-6)}`;
}

function partitionKey(roomId = currentRoomId, peerId = localPeerId) {
  return `${roomId}::${peerId}`;
}

// ---------------- IndexedDB (swarm_crdt_db) ----------------

function openSwarmDb() {
  return new Promise((resolve, reject) => {
    if (!("indexedDB" in window)) {
      reject(new Error("IndexedDB unavailable"));
      return;
    }
    const request = window.indexedDB.open(DB_NAME, DB_VERSION);
    request.onupgradeneeded = () => {
      const db = request.result;
      if (!db.objectStoreNames.contains(STORE_LOGS)) {
        db.createObjectStore(STORE_LOGS, { keyPath: "partitionKey" });
      }
      if (!db.objectStoreNames.contains(STORE_TASKS)) {
        const taskStore = db.createObjectStore(STORE_TASKS, { keyPath: "entryKey" });
        taskStore.createIndex("by_partition", "partitionKey", { unique: false });
      }
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error || new Error("Failed to open IndexedDB"));
  });
}

async function loadPersistedState() {
  try {
    const db = await openSwarmDb();
    const key = partitionKey();
    const record = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_LOGS, "readonly");
      const store = tx.objectStore(STORE_LOGS);
      const req = store.get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => reject(req.error);
    });
    db.close();
    if (record && record.state && Array.isArray(record.state.ops)) {
      localState = mergeCrdtStates(createCrdtState(), record.state);
      logWire(
        "IndexedDB",
        `Loaded ${localState.ops.length} CRDT ops from swarm_crdt_db (${key})`
      );
    } else {
      localState = createCrdtState();
    }
  } catch (err) {
    localState = createCrdtState();
    logWire(
      "IndexedDB",
      `Persistence fallback to memory (${err instanceof Error ? err.message : String(err)})`
    );
  }
}

async function persistLocalState() {
  const key = partitionKey();
  const tasks = Object.values(localState.tasks || {});
  try {
    const db = await openSwarmDb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction([STORE_LOGS, STORE_TASKS], "readwrite");
      const logStore = tx.objectStore(STORE_LOGS);
      const taskStore = tx.objectStore(STORE_TASKS);
      const idx = taskStore.index("by_partition");

      logStore.put({
        partitionKey: key,
        roomId: currentRoomId,
        peerId: localPeerId,
        digest: computeLogDigest(localState),
        state: localState,
        updatedAt: Date.now(),
      });

      const cursorReq = idx.openCursor(IDBKeyRange.only(key));
      cursorReq.onsuccess = () => {
        const cursor = cursorReq.result;
        if (cursor) {
          cursor.delete();
          cursor.continue();
        } else {
          for (const task of tasks) {
            taskStore.put({
              entryKey: `${key}::${task.taskId}`,
              partitionKey: key,
              roomId: currentRoomId,
              peerId: localPeerId,
              taskId: task.taskId,
              title: task.title,
              status: task.status,
              assignee: task.assignee,
              lamport: task.lamport,
              removed: task.removed,
              updatedAt: Date.now(),
            });
          }
        }
      };

      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
    db.close();
  } catch (err) {
    logWire(
      "IndexedDB",
      `Write failed (${err instanceof Error ? err.message : String(err)})`
    );
  }
}

async function wipeLocalPartition() {
  const key = partitionKey();
  try {
    const db = await openSwarmDb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction([STORE_LOGS, STORE_TASKS], "readwrite");
      tx.objectStore(STORE_LOGS).delete(key);
      const idx = tx.objectStore(STORE_TASKS).index("by_partition");
      const cursorReq = idx.openCursor(IDBKeyRange.only(key));
      cursorReq.onsuccess = () => {
        const cursor = cursorReq.result;
        if (cursor) {
          cursor.delete();
          cursor.continue();
        }
      };
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
    db.close();
  } catch {
    // Ignore storage unavailability
  }
  localState = createCrdtState();
  remoteReportedDigest = null;
  remoteReportedClock = 0;
  logWire("IndexedDB", `Cleared partition ${key} in swarm_crdt_db`);
  renderAll();
  await refreshStorageAndLocksView();
}

async function readAllDbEntriesForRoom() {
  try {
    const db = await openSwarmDb();
    const logs = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_LOGS, "readonly");
      const req = tx.objectStore(STORE_LOGS).getAll();
      req.onsuccess = () => resolve(req.result || []);
      req.onerror = () => reject(req.error);
    });
    const tasks = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_TASKS, "readonly");
      const req = tx.objectStore(STORE_TASKS).getAll();
      req.onsuccess = () => resolve(req.result || []);
      req.onerror = () => reject(req.error);
    });
    db.close();
    return {
      database: DB_NAME,
      roomLogs: logs
        .filter((r) => r.roomId === currentRoomId)
        .map((r) => ({
          partitionKey: r.partitionKey,
          opsCount: r.state?.ops?.length ?? 0,
          clock: r.state?.clock ?? 0,
          digest: r.digest,
          updatedAt: new Date(r.updatedAt).toISOString(),
        })),
      persistedTasks: tasks
        .filter((t) => t.roomId === currentRoomId)
        .map((t) => ({
          partitionKey: t.partitionKey,
          taskId: t.taskId,
          title: t.title,
          status: t.status,
          removed: t.removed,
          lamport: t.lamport,
        })),
    };
  } catch (err) {
    return { error: err instanceof Error ? err.message : String(err) };
  }
}

// ---------------- Web Locks API ----------------

function lockName() {
  return `swarm-leader-${currentRoomId}`;
}

async function acquireCoordinatorLock() {
  if (!("locks" in navigator)) {
    lockStatusText = "Web Locks API unsupported";
    lockStatusMode = "contended";
    renderTelemetry();
    return false;
  }

  if (releaseCoordinatorLock) {
    logWire("WebLocks", `${localPeerId} already holds ${lockName()}`);
    return true;
  }

  let acquired = false;
  await new Promise((resolveProbe) => {
    navigator.locks.request(lockName(), { ifAvailable: true }, async (lock) => {
      if (!lock) {
        lockStatusText = `Contended (${lockName()} held by other peer)`;
        lockStatusMode = "contended";
        logWire("WebLocks", `ifAvailable=true returned null — ${lockName()} already held`);
        renderTelemetry();
        resolveProbe(false);
        return;
      }

      acquired = true;
      lockStatusText = `Leader Lock Held (${localPeerId})`;
      lockStatusMode = "held";
      logWire("WebLocks", `Acquired exclusive Web Lock "${lock.name}"`);
      sendDataChannelFrame({
        kind: "lock:notice",
        peerId: localPeerId,
        lockName: lock.name,
        held: true,
      });
      renderTelemetry();
      resolveProbe(true);

      await new Promise((releaseResolve) => {
        releaseCoordinatorLock = () => {
          releaseCoordinatorLock = null;
          releaseResolve();
        };
      });

      lockStatusText = "Unlocked";
      lockStatusMode = "neutral";
      logWire("WebLocks", `Released exclusive Web Lock "${lock.name}"`);
      sendDataChannelFrame({
        kind: "lock:notice",
        peerId: localPeerId,
        lockName: lock.name,
        held: false,
      });
      renderTelemetry();
    });
  });

  await refreshStorageAndLocksView();
  return acquired;
}

function releaseLockNow() {
  if (releaseCoordinatorLock) {
    releaseCoordinatorLock();
    return true;
  }
  return false;
}

async function refreshStorageAndLocksView() {
  if (!el.storageLocksView) return;
  let lockSnapshot = { supported: false };
  if ("locks" in navigator && typeof navigator.locks.query === "function") {
    try {
      const q = await navigator.locks.query();
      lockSnapshot = {
        supported: true,
        targetLock: lockName(),
        held: (q.held || []).map((l) => ({ name: l.name, mode: l.mode, clientId: l.clientId })),
        pending: (q.pending || []).map((l) => ({ name: l.name, mode: l.mode, clientId: l.clientId })),
      };
    } catch (err) {
      lockSnapshot = { supported: false, error: String(err) };
    }
  }
  const dbSnapshot = await readAllDbEntriesForRoom();
  highlightElement(
    el.storageLocksView,
    JSON.stringify(
      {
        webLocks: lockSnapshot,
        indexedDB: dbSnapshot,
      },
      null,
      2
    ),
    "json"
  );
}

// ---------------- Rendering (DOM API only) ----------------

function setStatusPill(element, text, variant) {
  if (!element) return;
  element.textContent = text;
  element.className = `status-pill status-${variant}`;
}

function renderTelemetry() {
  const digest = computeLogDigest(localState);
  const activeTasks = listActiveTasks(localState);
  const totalTaskEntries = Object.keys(localState.tasks || {}).length;
  const tombstones = Math.max(0, totalTaskEntries - activeTasks.length);

  if (el.peerDigest) {
    el.peerDigest.textContent = shortHex(digest);
    el.peerDigest.title = digest;
  }
  if (el.peerClock) {
    el.peerClock.textContent = String(localState.clock);
  }
  if (el.peerOpsCount) {
    el.peerOpsCount.textContent = `${localState.ops.length} ops`;
  }
  if (el.idbCount) {
    el.idbCount.textContent = `${totalTaskEntries} records (${tombstones} tombstones)`;
  }
  if (el.tombstoneSummary) {
    el.tombstoneSummary.textContent = `${tombstones} tombstone${tombstones === 1 ? "" : "s"}`;
  }
  if (el.remoteDigest) {
    el.remoteDigest.textContent = remoteReportedDigest ? shortHex(remoteReportedDigest) : "—";
    if (remoteReportedDigest) {
      el.remoteDigest.title = remoteReportedDigest;
    }
  }
  if (el.lockBadge) {
    el.lockBadge.textContent = lockStatusText;
    el.lockBadge.className =
      lockStatusMode === "held"
        ? "lock-badge is-held"
        : lockStatusMode === "contended"
        ? "lock-badge is-contended"
        : "lock-badge";
  }
  if (el.btnAcquireLock) {
    el.btnAcquireLock.disabled = Boolean(releaseCoordinatorLock);
  }
  if (el.btnReleaseLock) {
    el.btnReleaseLock.disabled = !releaseCoordinatorLock;
  }
  if (el.pairedDigestMatch) {
    if (!dataChannel || dataChannel.readyState !== "open") {
      setStatusPill(el.pairedDigestMatch, "Peer Convergence: Pending P2P", "neutral");
    } else if (!remoteReportedDigest) {
      setStatusPill(el.pairedDigestMatch, "Peer Convergence: Handshaking", "signaling");
    } else if (remoteReportedDigest === digest) {
      setStatusPill(
        el.pairedDigestMatch,
        `DIGEST MATCH ✓ (${shortHex(digest)})`,
        "ok"
      );
    } else {
      setStatusPill(el.pairedDigestMatch, "CONVERGING…", "warn");
    }
  }
  if (el.crdtJsonView) {
    highlightElement(
      el.crdtJsonView,
      JSON.stringify(
        {
          peerId: localPeerId,
          roomId: currentRoomId,
          digest,
          clock: localState.clock,
          opsCount: localState.ops.length,
          tasks: localState.tasks,
          ops: localState.ops,
        },
        null,
        2
      ),
      "json"
    );
  }
  updateWireMetrics();
}

function renderTaskList() {
  if (!el.taskList) return;
  const active = listActiveTasks(localState);

  if (active.length === 0) {
    const empty = document.createElement("li");
    empty.className = "task-empty";
    empty.textContent = "No active tasks in local CRDT log. Enqueue an operation above.";
    el.taskList.replaceChildren(empty);
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const task of active) {
    const li = document.createElement("li");
    li.className = "task-item";

    const top = document.createElement("div");
    top.className = "task-top";

    const title = document.createElement("span");
    title.className = "task-title";
    title.textContent = task.title;

    const statusBadge = document.createElement("span");
    const statusVariant =
      task.status === "completed"
        ? "ok"
        : task.status === "claimed"
        ? "signaling"
        : "neutral";
    statusBadge.className = `status-pill status-${statusVariant}`;
    statusBadge.textContent = task.status;

    top.append(title, statusBadge);

    const meta = document.createElement("div");
    meta.className = "task-meta";
    const metaParts = [
      `id:${task.taskId}`,
      `role:${task.role}`,
      `@L${task.lamport}`,
      `by:${task.updatedBy}`,
    ];
    if (task.assignee) {
      metaParts.push(`assignee:${task.assignee}`);
    }
    for (const part of metaParts) {
      const span = document.createElement("span");
      span.textContent = part;
      meta.appendChild(span);
    }

    const actions = document.createElement("div");
    actions.className = "task-actions";

    const claimBtn = document.createElement("button");
    claimBtn.type = "button";
    claimBtn.className = "btn btn-secondary btn-compact";
    claimBtn.textContent = task.status === "claimed" ? "Re-claim" : "Claim";
    claimBtn.addEventListener("click", () => {
      void emitLocalOperation({
        op: "claim",
        payload: { taskId: task.taskId, assignee: localPeerId },
      });
    });

    const completeBtn = document.createElement("button");
    completeBtn.type = "button";
    completeBtn.className = "btn btn-secondary btn-compact";
    completeBtn.textContent = "Complete";
    completeBtn.disabled = task.status === "completed";
    completeBtn.addEventListener("click", () => {
      void emitLocalOperation({
        op: "complete",
        payload: { taskId: task.taskId, assignee: task.assignee || localPeerId },
      });
    });

    const removeBtn = document.createElement("button");
    removeBtn.type = "button";
    removeBtn.className = "btn btn-danger-outline btn-compact";
    removeBtn.textContent = "Remove";
    removeBtn.addEventListener("click", () => {
      void emitLocalOperation({
        op: "remove",
        payload: { taskId: task.taskId },
      });
    });

    actions.append(claimBtn, completeBtn, removeBtn);
    li.append(top, meta, actions);
    fragment.appendChild(li);
  }

  el.taskList.replaceChildren(fragment);
}

function updateConnectionVisuals() {
  const dcOpen = Boolean(dataChannel && dataChannel.readyState === "open");
  const pcState = peerConnection ? peerConnection.connectionState : "new";

  if (dcOpen) {
    setStatusPill(el.connStatus, "P2P CONNECTED — Server Off-Path", "ok");
  } else if (isSignalingActive || pcState === "connecting") {
    setStatusPill(el.connStatus, "SIGNALING (DO Ephemeral)", "signaling");
  } else if (pcState === "failed" || pcState === "disconnected") {
    setStatusPill(el.connStatus, `ICE ${pcState.toUpperCase()}`, "warn");
  } else {
    setStatusPill(el.connStatus, "IDLE", "neutral");
  }

  if (el.btnConnect) {
    el.btnConnect.disabled = dcOpen || isSignalingActive;
  }
  if (el.btnDisconnect) {
    el.btnDisconnect.disabled = !peerConnection && !isSignalingActive;
  }
  if (el.btnSyncFull) {
    el.btnSyncFull.disabled = !dcOpen;
  }

  if (el.svgP2pLink) {
    el.svgP2pLink.classList.toggle("is-disconnected", !dcOpen);
  }
  if (el.svgP2pState) {
    el.svgP2pState.textContent = dcOpen
      ? "P2P OPEN · Server Off-Path"
      : isSignalingActive
      ? "Negotiating SDP / ICE…"
      : "Awaiting Handshake";
  }
  if (el.svgDoStatus) {
    el.svgDoStatus.textContent = dcOpen
      ? "Signaling Idle (Off-Path) · 0 task payloads"
      : "Signaling Plane: Ephemeral Relay Only";
  }
}

function renderAll() {
  renderTelemetry();
  renderTaskList();
  updateConnectionVisuals();
}

// ---------------- CRDT Operation Sync over RTCDataChannel ----------------

function sendDataChannelFrame(frame) {
  if (!dataChannel || dataChannel.readyState !== "open") {
    return false;
  }
  const encoded = JSON.stringify(frame);
  dataChannel.send(encoded);
  dcTxFrames += 1;
  updateWireMetrics();
  return true;
}

async function emitLocalOperation({ op, payload, explicitLamport }) {
  const opId = `${localPeerId}-${Date.now().toString(36)}-${crypto.randomUUID().slice(0, 6)}`;
  const lamport =
    typeof explicitLamport === "number" && Number.isFinite(explicitLamport)
      ? Math.floor(explicitLamport)
      : localState.clock + 1;

  localState = appendOperation(localState, {
    id: opId,
    peerId: localPeerId,
    lamport,
    op,
    payload,
  });

  await persistLocalState();
  const digest = computeLogDigest(localState);
  const appendedOp = localState.ops.find((item) => item.id === opId);

  if (appendedOp) {
    const sent = sendDataChannelFrame({
      kind: "crdt:op",
      peerId: localPeerId,
      op: appendedOp,
      digest,
      clock: localState.clock,
    });
    logWire(
      sent ? "RTCDataChannel TX" : "Local CRDT",
      `${op} (${appendedOp.id} @L${appendedOp.lamport}) · digest=${shortHex(digest)}${
        sent ? "" : " [queued locally until P2P opens]"
      }`
    );
  }

  renderAll();
  await refreshStorageAndLocksView();
}

async function handleIncomingDataChannelMessage(rawData) {
  let msg;
  try {
    msg = JSON.parse(String(rawData));
  } catch {
    return;
  }

  dcRxFrames += 1;

  if (msg.kind === "crdt:op" && msg.op) {
    const beforeDigest = computeLogDigest(localState);
    const incomingState = {
      version: 1,
      clock: typeof msg.op.lamport === "number" ? msg.op.lamport : 0,
      ops: [msg.op],
      tasks: {},
    };
    localState = mergeCrdtStates(localState, incomingState);
    await persistLocalState();
    const afterDigest = computeLogDigest(localState);

    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : afterDigest;
    remoteReportedClock = typeof msg.clock === "number" ? msg.clock : localState.clock;

    logWire(
      "RTCDataChannel RX",
      `Merged op ${msg.op.id} (${msg.op.op} @L${msg.op.lamport} from ${msg.op.peerId}) · digest ${shortHex(
        beforeDigest
      )} -> ${shortHex(afterDigest)}`
    );

    sendDataChannelFrame({
      kind: "crdt:ack",
      peerId: localPeerId,
      digest: afterDigest,
      clock: localState.clock,
      opsCount: localState.ops.length,
    });

    renderAll();
    await refreshStorageAndLocksView();
    return;
  }

  if (msg.kind === "crdt:sync" && msg.state) {
    localState = mergeCrdtStates(localState, msg.state);
    await persistLocalState();
    const afterDigest = computeLogDigest(localState);

    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : null;
    remoteReportedClock = msg.state?.clock || 0;

    logWire(
      "RTCDataChannel RX",
      `Merged full CRDT sync (${msg.state.ops?.length ?? 0} ops from ${msg.peerId}) · digest=${shortHex(
        afterDigest
      )}`
    );

    sendDataChannelFrame({
      kind: "crdt:ack",
      peerId: localPeerId,
      digest: afterDigest,
      clock: localState.clock,
      opsCount: localState.ops.length,
    });

    renderAll();
    await refreshStorageAndLocksView();
    return;
  }

  if (msg.kind === "crdt:ack") {
    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : remoteReportedDigest;
    remoteReportedClock = typeof msg.clock === "number" ? msg.clock : remoteReportedClock;
    logWire(
      "RTCDataChannel RX",
      `Peer ${msg.peerId} ack digest=${shortHex(remoteReportedDigest)} (${msg.opsCount} ops)`
    );
    renderTelemetry();
    return;
  }

  if (msg.kind === "lock:notice") {
    logWire(
      "RTCDataChannel RX",
      `Peer ${msg.peerId} ${msg.held ? "acquired" : "released"} Web Lock ${msg.lockName}`
    );
    updateWireMetrics();
    await refreshStorageAndLocksView();
  }
}

// ---------------- Ephemeral Durable Object Signaling + WebRTC ----------------

async function postSignalToDo(body) {
  doHttpCalls += 1;
  updateWireMetrics();

  const res = await fetch(`/api/room/${encodeURIComponent(currentRoomId)}/signal`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      fromPeer: localPeerId,
      toPeer: remotePeerId,
      ...body,
    }),
  });
  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`DO signal POST failed (${res.status}): ${errText}`);
  }
  return res.json();
}

async function fetchSignalsFromDo() {
  doHttpCalls += 1;
  updateWireMetrics();

  const url = `/api/room/${encodeURIComponent(currentRoomId)}/signals?forPeer=${encodeURIComponent(
    localPeerId
  )}&afterSeq=${afterSeq}`;
  const res = await fetch(url, { cache: "no-store" });
  if (!res.ok) {
    throw new Error(`DO signals GET failed (${res.status})`);
  }
  return res.json();
}

function stopSignalPolling() {
  if (signalPollTimer !== null) {
    window.clearInterval(signalPollTimer);
    signalPollTimer = null;
  }
  isSignalingActive = false;
  updateConnectionVisuals();
}

function getIceConfiguration() {
  const mode = el.iceMode ? el.iceMode.value : "host-plus-stun";
  if (mode === "host-only") {
    return { iceServers: [] };
  }
  return {
    iceServers: [{ urls: "stun:stun.cloudflare.com:3478" }],
  };
}

function attachDataChannel(channel) {
  dataChannel = channel;
  dataChannel.onopen = () => {
    logWire(
      "RTCDataChannel",
      `Channel "${channel.label}" OPEN (server now off data path; pausing DO polling)`
    );
    stopSignalPolling();
    updateConnectionVisuals();
    const digest = computeLogDigest(localState);
    sendDataChannelFrame({
      kind: "crdt:sync",
      peerId: localPeerId,
      state: localState,
      digest,
    });
    renderTelemetry();
  };

  dataChannel.onclose = () => {
    logWire("RTCDataChannel", `Channel "${channel.label}" closed`);
    updateConnectionVisuals();
  };

  dataChannel.onerror = (ev) => {
    logWire("RTCDataChannel", `Channel error: ${ev.type}`);
  };

  dataChannel.onmessage = (ev) => {
    void handleIncomingDataChannelMessage(ev.data);
  };
}

async function drainPendingCandidates(pc) {
  while (pendingIceCandidates.length > 0 && pc.remoteDescription) {
    const cand = pendingIceCandidates.shift();
    if (cand) {
      await pc.addIceCandidate(cand);
    }
  }
}

async function handleSignalingRecord(record) {
  const pc = peerConnection;
  if (!pc) return;
  const body = record.body;
  if (!body || typeof body !== "object") return;

  if (body.type === "offer" || body.type === "answer") {
    const description = body.sdp;
    const readyForOffer =
      !makingOffer &&
      (pc.signalingState === "stable" || isSettingRemoteAnswerPending);
    const offerCollision = description.type === "offer" && !readyForOffer;

    ignoreOffer = !isPolitePeer && offerCollision;
    if (ignoreOffer) {
      logWire("DO Signaling", `Ignored colliding offer (impolite peer) seq=${record.seq}`);
      return;
    }

    isSettingRemoteAnswerPending = description.type === "answer";
    await pc.setRemoteDescription(description);
    isSettingRemoteAnswerPending = false;
    logWire("DO Signaling", `Applied remote ${description.type} (seq=${record.seq})`);

    await drainPendingCandidates(pc);

    if (description.type === "offer") {
      await pc.setLocalDescription();
      if (pc.localDescription) {
        await postSignalToDo({
          type: pc.localDescription.type,
          sdp: {
            type: pc.localDescription.type,
            sdp: pc.localDescription.sdp,
          },
        });
        logWire("DO Signaling", `Posted SDP answer for ${remotePeerId}`);
      }
    }
    return;
  }

  if (body.type === "candidate") {
    if (!body.candidate) return;
    if (!pc.remoteDescription) {
      pendingIceCandidates.push(body.candidate);
      return;
    }
    try {
      await pc.addIceCandidate(body.candidate);
    } catch (err) {
      if (!ignoreOffer) {
        logWire("ICE", `Candidate warning: ${err instanceof Error ? err.message : String(err)}`);
      }
    }
  }
}

async function pollSignalsOnce() {
  if (!peerConnection || !isSignalingActive) return;
  try {
    const data = await fetchSignalsFromDo();
    if (typeof data.latestSeq === "number" && data.latestSeq > afterSeq) {
      afterSeq = data.latestSeq;
    }
    if (Array.isArray(data.signals)) {
      for (const sig of data.signals) {
        await handleSignalingRecord(sig);
      }
    }
  } catch (err) {
    logWire("DO Signaling", `Poll error: ${err instanceof Error ? err.message : String(err)}`);
  }
}

function closePeerConnection() {
  stopSignalPolling();
  if (dataChannel) {
    try {
      dataChannel.close();
    } catch {
      // ignore
    }
    dataChannel = null;
  }
  if (peerConnection) {
    try {
      peerConnection.close();
    } catch {
      // ignore
    }
    peerConnection = null;
  }
  makingOffer = false;
  ignoreOffer = false;
  isSettingRemoteAnswerPending = false;
  pendingIceCandidates = [];
  updateConnectionVisuals();
}

async function startPeerConnection({ resetSeq = false } = {}) {
  closePeerConnection();
  if (resetSeq) {
    afterSeq = 0;
  }

  const iceConfig = getIceConfiguration();
  const pc = new RTCPeerConnection(iceConfig);
  peerConnection = pc;
  isSignalingActive = true;
  updateConnectionVisuals();

  pc.onicecandidate = async ({ candidate }) => {
    if (!candidate) return;
    try {
      await postSignalToDo({
        type: "candidate",
        candidate: {
          candidate: candidate.candidate,
          sdpMid: candidate.sdpMid,
          sdpMLineIndex: candidate.sdpMLineIndex,
          usernameFragment: candidate.usernameFragment,
        },
      });
    } catch (err) {
      logWire("ICE", `Failed posting candidate: ${err instanceof Error ? err.message : String(err)}`);
    }
  };

  pc.onnegotiationneeded = async () => {
    try {
      makingOffer = true;
      await pc.setLocalDescription();
      if (pc.localDescription) {
        await postSignalToDo({
          type: pc.localDescription.type,
          sdp: {
            type: pc.localDescription.type,
            sdp: pc.localDescription.sdp,
          },
        });
        logWire("DO Signaling", `Posted SDP ${pc.localDescription.type} to /api/room/${currentRoomId}/signal`);
      }
    } catch (err) {
      logWire("DO Signaling", `Negotiation error: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      makingOffer = false;
    }
  };

  pc.onconnectionstatechange = () => {
    logWire("WebRTC", `PeerConnection state -> ${pc.connectionState}`);
    if (pc.connectionState === "failed" || pc.connectionState === "disconnected") {
      if (!isSignalingActive && dataChannel?.readyState !== "open") {
        isSignalingActive = true;
      }
    }
    updateConnectionVisuals();
  };

  pc.ondatachannel = (event) => {
    logWire("WebRTC", `Received remote RTCDataChannel "${event.channel.label}"`);
    attachDataChannel(event.channel);
  };

  // Initiator creates the ordered DataChannel immediately
  if (!isPolitePeer) {
    const channel = pc.createDataChannel("agent-crdt", { ordered: true });
    attachDataChannel(channel);
    logWire("WebRTC", `Created RTCDataChannel("agent-crdt") in room "${currentRoomId}"`);
  } else {
    logWire("WebRTC", `Listening for Peer A offer in room "${currentRoomId}"`);
  }

  await pollSignalsOnce();
  if (isSignalingActive) {
    signalPollTimer = window.setInterval(() => {
      void pollSignalsOnce();
    }, SIGNAL_POLL_MS);
  }
}

// ---------------- Paired Peer B Iframe Management ----------------

function buildPeerBUrl(autoconnectFlag) {
  const url = new URL(window.location.origin);
  url.searchParams.set("peer", "b");
  url.searchParams.set("room", currentRoomId);
  if (autoconnectFlag) {
    url.searchParams.set("autoconnect", "1");
  }
  return url;
}

function getMountedIframe() {
  return document.getElementById("peer-b-frame");
}

function mountPeerBIframe({ autoConnectPeerB = true } = {}) {
  if (!el.peerBContainer || localPeerId !== "peer-a") return;

  const iframeUrl = buildPeerBUrl(autoConnectPeerB);
  iframeUrl.searchParams.set("embed", "1");

  const iframe = document.createElement("iframe");
  iframe.id = "peer-b-frame";
  iframe.className = "peer-b-frame";
  iframe.title = `Peer B Embedded Workbench (${currentRoomId})`;
  iframe.src = iframeUrl.toString();

  el.peerBContainer.replaceChildren(iframe);

  if (el.btnUnmountPeerB) {
    el.btnUnmountPeerB.disabled = false;
  }
  if (el.pairedNote) {
    el.pairedNote.textContent = `Mounted /?peer=b&room=${currentRoomId}&embed=1 inside sandboxed iframe. Tasks sync strictly over WebRTC RTCDataChannel.`;
  }
  logWire("Workbench", `Mounted Peer B iframe (${iframeUrl.pathname}${iframeUrl.search})`);
  return iframe;
}

function unmountPeerBIframe() {
  if (!el.peerBContainer) return;
  const placeholder = document.createElement("div");
  placeholder.className = "iframe-placeholder";
  placeholder.id = "iframe-placeholder";

  const p1 = document.createElement("p");
  p1.textContent = "Peer B iframe is not mounted.";
  const p2 = document.createElement("p");
  p2.className = "placeholder-sub";
  p2.textContent =
    "Click 1. Spawn Peer B & Connect P2P or Mount Peer B to instantiate a live second peer.";

  placeholder.append(p1, p2);
  el.peerBContainer.replaceChildren(placeholder);

  if (el.btnUnmountPeerB) {
    el.btnUnmountPeerB.disabled = true;
  }
}

function waitForDataChannelOpen(timeoutMs = 12000) {
  if (dataChannel && dataChannel.readyState === "open") {
    return Promise.resolve(true);
  }
  return new Promise((resolve) => {
    const start = Date.now();
    const timer = window.setInterval(() => {
      if (dataChannel && dataChannel.readyState === "open") {
        window.clearInterval(timer);
        resolve(true);
      } else if (Date.now() - start >= timeoutMs) {
        window.clearInterval(timer);
        resolve(false);
      }
    }, 80);
  });
}

async function clearRoomSignals() {
  doHttpCalls += 1;
  updateWireMetrics();
  const res = await fetch(`/api/room/${encodeURIComponent(currentRoomId)}/signals`, {
    method: "DELETE",
  });
  const result = await res.json();
  logWire(
    "DO Signaling",
    `DELETE /api/room/${currentRoomId}/signals -> cleared ${result.deletedCount ?? 0} ephemeral rows`
  );
  afterSeq = 0;
  return result;
}

async function probeSignalingGuard422() {
  doHttpCalls += 1;
  updateWireMetrics();
  try {
    const res = await fetch(`/api/room/${encodeURIComponent(currentRoomId)}/signal`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        fromPeer: localPeerId,
        toPeer: remotePeerId,
        type: "offer",
        sdp: { type: "offer", sdp: "v=0\r\n" },
        tasks: [{ title: "Forbidden task payload probe" }],
      }),
    });
    let detail = "";
    try {
      const payload = await res.json();
      detail = typeof payload.error === "string" ? payload.error : JSON.stringify(payload);
    } catch {
      detail = res.statusText;
    }
    if (res.status === 422) {
      if (el.guardVerifyBadge) {
        setStatusPill(el.guardVerifyBadge, "422 Guard: REJECTED task payload", "ok");
      }
      logWire(
        "DO Guard 422",
        `POST /api/room/${currentRoomId}/signal with "tasks" -> HTTP 422 REJECTED (${detail})`
      );
    } else {
      if (el.guardVerifyBadge) {
        setStatusPill(el.guardVerifyBadge, `422 Guard: Unexpected HTTP ${res.status}`, "danger");
      }
      logWire(
        "DO Guard 422",
        `POST /api/room/${currentRoomId}/signal returned unexpected HTTP ${res.status} (${detail})`
      );
    }
  } catch (err) {
    logWire(
      "DO Guard 422",
      `Probe failed: ${err instanceof Error ? err.message : String(err)}`
    );
  }
}

async function verifyDurableObjectState() {
  doHttpCalls += 1;
  updateWireMetrics();
  const res = await fetch(`/api/room/${encodeURIComponent(currentRoomId)}/status`, {
    cache: "no-store",
  });
  const status = await res.json();
  if (el.doVerifyBadge) {
    setStatusPill(
      el.doVerifyBadge,
      `DO Server Tasks: ${status.serverTaskStorage} (${status.activeSignalCount} ephemeral signals)`,
      "ok"
    );
  }
  logWire(
    "DO Verify",
    `GET /api/room/${currentRoomId}/status -> serverTaskStorage=${status.serverTaskStorage}, activeSignals=${status.activeSignalCount}`
  );
  return status;
}

// ---------------- 3 Things To Try Orchestrators ----------------

async function runStep1SpawnAndConnect() {
  if (dataChannel && dataChannel.readyState === "open" && getMountedIframe()) {
    logWire("Step 1", "Peer A and Peer B are already connected over RTCDataChannel.");
    return true;
  }

  logWire("Step 1", `Clearing stale signals and connecting Peer A <-> Peer B in room "${currentRoomId}"…`);
  await clearRoomSignals();
  await startPeerConnection({ resetSeq: true });
  mountPeerBIframe({ autoConnectPeerB: true });

  const opened = await waitForDataChannelOpen(12000);
  if (opened) {
    logWire("Step 1", "RTCDataChannel open! Server polling stopped — server is now off the data path.");
    await verifyDurableObjectState();
  } else {
    logWire("Step 1", "Timed out waiting for RTCDataChannel open; check ICE mode or inspect wire log.");
  }
  return opened;
}

async function runStep2ConcurrentOps() {
  const ready = await runStep1SpawnAndConnect();
  if (!ready) return;

  if (!remoteReportedDigest) {
    await new Promise((r) => window.setTimeout(r, 250));
  }

  const targetLamport = Math.max(localState.clock, remoteReportedClock) + 1;
  const frame = getMountedIframe();
  if (frame && frame.contentWindow) {
    // UI-only trigger so Peer B initiates its own independent local CRDT operation
    frame.contentWindow.postMessage(
      {
        type: "ui:dispatch-concurrent",
        targetLamport,
        title: `Audit Web Locks state (peer-b @L${targetLamport})`,
      },
      window.location.origin
    );
  }

  await emitLocalOperation({
    op: "enqueue",
    explicitLamport: targetLamport,
    payload: {
      title: `Validate CSP headers (peer-a @L${targetLamport})`,
      role: "verifier",
    },
  });

  logWire(
    "Step 2",
    `Dispatched concurrent ops at colliding Lamport clock @L${targetLamport} across Peer A and Peer B.`
  );
}

async function runStep3LocksAndStorage() {
  if (el.wireDetailsLocks) {
    el.wireDetailsLocks.open = true;
  }
  await acquireCoordinatorLock();
  const frame = getMountedIframe();
  if (frame && frame.contentWindow) {
    frame.contentWindow.postMessage({ type: "ui:probe-lock" }, window.location.origin);
  }
  await refreshStorageAndLocksView();
}

// ---------------- Event Bindings ----------------

function updateRoomShareUrl() {
  const shareUrl = buildPeerBUrl(false).toString();
  if (el.shareRoomUrl) {
    el.shareRoomUrl.textContent = shareUrl;
  }
  if (el.roomInput) {
    el.roomInput.value = currentRoomId;
  }
}

async function switchRoom(nextRoomRaw) {
  const check = validateRoomId(nextRoomRaw);
  if (!check.ok) {
    logWire("Room", `Invalid room slug: ${check.error}`);
    return;
  }
  closePeerConnection();
  releaseLockNow();
  unmountPeerBIframe();
  currentRoomId = check.roomId;
  remoteReportedDigest = null;
  remoteReportedClock = 0;

  const nextUrl = new URL(window.location.href);
  nextUrl.searchParams.set("room", currentRoomId);
  window.history.replaceState({}, "", nextUrl.toString());

  updateRoomShareUrl();
  await loadPersistedState();
  renderAll();
  await refreshStorageAndLocksView();
  logWire("Room", `Switched to room "${currentRoomId}"`);
}

function bindEvents() {
  window.addEventListener("message", (event) => {
    if (event.origin !== window.location.origin) return;
    const msg = event.data;
    if (!msg || typeof msg !== "object") return;

    if (msg.type === "ui:dispatch-concurrent") {
      const targetLamport =
        typeof msg.targetLamport === "number" ? msg.targetLamport : localState.clock + 1;
      const title =
        typeof msg.title === "string" ? msg.title : `Peer op @L${targetLamport}`;
      void emitLocalOperation({
        op: "enqueue",
        explicitLamport: targetLamport,
        payload: { title, role: "executor" },
      });
    } else if (msg.type === "ui:probe-lock") {
      void acquireCoordinatorLock();
    }
  });

  if (el.roomForm) {
    el.roomForm.addEventListener("submit", (event) => {
      event.preventDefault();
      if (el.roomInput) {
        void switchRoom(el.roomInput.value);
      }
    });
  }

  if (el.btnCopyRoomUrl) {
    el.btnCopyRoomUrl.addEventListener("click", async () => {
      const target = buildPeerBUrl(false).toString();
      try {
        await navigator.clipboard.writeText(target);
        if (el.copyFeedback) {
          el.copyFeedback.textContent = "Copied Tab 2 Room URL to clipboard.";
        }
      } catch {
        if (el.copyFeedback) {
          el.copyFeedback.textContent = "Select and copy the URL above manually.";
        }
      }
    });
  }

  if (el.btnTest422) {
    el.btnTest422.addEventListener("click", () => {
      void probeSignalingGuard422();
    });
  }

  if (el.btnCheckDo) {
    el.btnCheckDo.addEventListener("click", () => {
      void verifyDurableObjectState();
    });
  }

  if (el.btnClearSignals) {
    el.btnClearSignals.addEventListener("click", () => {
      void clearRoomSignals().then(() => verifyDurableObjectState());
    });
  }

  if (el.btnConnect) {
    el.btnConnect.addEventListener("click", () => {
      void startPeerConnection({ resetSeq: true });
    });
  }

  if (el.btnDisconnect) {
    el.btnDisconnect.addEventListener("click", () => {
      closePeerConnection();
      logWire("WebRTC", "Disconnected local peer connection");
    });
  }

  if (el.btnAcquireLock) {
    el.btnAcquireLock.addEventListener("click", () => {
      void acquireCoordinatorLock();
    });
  }

  if (el.btnReleaseLock) {
    el.btnReleaseLock.addEventListener("click", () => {
      releaseLockNow();
      void refreshStorageAndLocksView();
    });
  }

  if (el.btnSyncFull) {
    el.btnSyncFull.addEventListener("click", () => {
      const digest = computeLogDigest(localState);
      const ok = sendDataChannelFrame({
        kind: "crdt:sync",
        peerId: localPeerId,
        state: localState,
        digest,
      });
      if (ok) {
        logWire("RTCDataChannel TX", `Pushed full CRDT state (${localState.ops.length} ops)`);
      }
    });
  }

  if (el.btnClearIdb) {
    el.btnClearIdb.addEventListener("click", () => {
      void wipeLocalPartition();
    });
  }

  if (el.taskForm) {
    el.taskForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const title = el.taskTitle ? el.taskTitle.value.trim() : "";
      const role = el.taskRole ? el.taskRole.value : "planner";
      if (!title) return;
      if (el.taskTitle) el.taskTitle.value = "";
      void emitLocalOperation({
        op: "enqueue",
        payload: { title, role },
      });
    });
  }

  if (el.btnMountPeerB) {
    el.btnMountPeerB.addEventListener("click", () => {
      mountPeerBIframe({ autoConnectPeerB: true });
    });
  }

  if (el.btnUnmountPeerB) {
    el.btnUnmountPeerB.addEventListener("click", () => {
      unmountPeerBIframe();
    });
  }

  if (el.btnTryConnect) {
    el.btnTryConnect.addEventListener("click", () => {
      void runStep1SpawnAndConnect();
    });
  }

  if (el.btnTryConcurrent) {
    el.btnTryConcurrent.addEventListener("click", () => {
      void runStep2ConcurrentOps();
    });
  }

  if (el.btnTryLock) {
    el.btnTryLock.addEventListener("click", () => {
      void runStep3LocksAndStorage();
    });
  }

  if (el.btnClearWire) {
    el.btnClearWire.addEventListener("click", () => {
      wireLines.length = 0;
      if (el.wireLog) {
        highlightElement(el.wireLog, "Wire inspector cleared.", "plain");
      }
    });
  }

  if (el.btnRefreshStorage) {
    el.btnRefreshStorage.addEventListener("click", () => {
      void refreshStorageAndLocksView();
    });
  }

  window.addEventListener("beforeunload", () => {
    releaseLockNow();
    closePeerConnection();
  });
}

function highlightStaticCodeBlocks() {
  for (const codeEl of document.querySelectorAll("pre.blueprint-code code")) {
    highlightElement(codeEl, undefined, codeEl.dataset?.lang || "js");
  }
}

async function boot() {
  highlightStaticCodeBlocks();
  if (localPeerId === "peer-b") {
    if (el.peerKicker) {
      el.peerKicker.textContent = isEmbed ? "PAIRED EMBEDDED PEER" : "SECOND TAB WORKBENCH";
    }
    if (el.peerHeading) {
      el.peerHeading.textContent = "Peer B · Polite Responder";
    }
    if (!isEmbed && el.peerBContainer) {
      const note = document.createElement("div");
      note.className = "iframe-placeholder";
      const p = document.createElement("p");
      p.textContent = `Running as Peer B in standalone tab for room "${currentRoomId}". Keep Peer A open in Tab 1 and click Connect P2P.`;
      note.appendChild(p);
      el.peerBContainer.replaceChildren(note);
      if (el.btnMountPeerB) el.btnMountPeerB.disabled = true;
    }
  }

  updateRoomShareUrl();
  bindEvents();
  await loadPersistedState();
  renderAll();
  await refreshStorageAndLocksView();
  logWire(
    "Boot",
    `Initialized ${localPeerId} in room "${currentRoomId}" (polite=${isPolitePeer})`
  );

  if (autoConnect) {
    await startPeerConnection({ resetSeq: true });
  }
}

void boot();
