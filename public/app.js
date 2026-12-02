import {
  appendOperation,
  computeDeltaOps,
  computeLogDigest,
  computeVectorClock,
  createCrdtState,
  listActiveTasks,
  mergeCrdtStates,
  validateRoomId,
} from "./lib/crdt-log.js";
import { summarizeIceStats } from "./lib/ice-stats.js";
import { highlightElement } from "./lib/syntax-highlight.js";
import {
  FLOW_STEP_IDS,
  buildStepReadout,
  createFlowState,
  flowActionForOp,
  flowStepClasses,
  flowStepStatusLabel,
  getFlowStep,
  reduceFlowState,
} from "./lib/swarm-flow.js";
import {
  OUTAGE_SCENARIO,
  cleanText,
  groupTasksByLane,
  laneCounts,
  makeTaskId,
  normalizeRole,
  peerLabel,
  relayOps,
} from "./lib/relay-desk.js";
import { renderRelayBoard } from "./lib/relay-board-view.js";

const DB_NAME = "swarm_crdt_db";
const DB_VERSION = 1;
const STORE_LOGS = "peer_logs";
const STORE_TASKS = "task_entries";
const SIGNAL_POLL_MS = 350;
const ICE_STATS_POLL_MS = 2000;

const params = new URLSearchParams(window.location.search);
const initialPeer = params.get("peer") === "b" ? "peer-b" : "peer-a";
const isPeerEmbed = initialPeer === "peer-b" && params.get("embed") === "1";
const isOuterEmbed =
  !isPeerEmbed && (params.get("embed") === "1" || window.self !== window.top);
const autoConnect = params.get("autoconnect") === "1";

if (isOuterEmbed || isPeerEmbed) {
  document.documentElement.dataset.embed = "1";
}
if (isPeerEmbed) {
  document.documentElement.classList.add("is-embed", "is-peer-embed");
}

const rawRoomParam = params.get("room") || "demo-room";
const initialRoomCheck = validateRoomId(rawRoomParam);
let currentRoomId = initialRoomCheck.ok ? initialRoomCheck.roomId : "demo-room";
const localPeerId = initialPeer;
const remotePeerId = localPeerId === "peer-a" ? "peer-b" : "peer-a";
const isPolitePeer = localPeerId > remotePeerId; // "peer-b" > "peer-a" -> Peer B is polite

/** @type {import("./lib/crdt-log.d.ts").CrdtState} */
let localState = createCrdtState();
let currentLocalDigest = computeLogDigest(localState);
/** @type {string | null} */
let remoteReportedDigest = null;
let remoteReportedClock = 0;

/** @type {RTCPeerConnection | null} */
let peerConnection = null;
/** @type {RTCDataChannel | null} */
let dataChannel = null;
let connectionEpoch = 0;
let makingOffer = false;
let ignoreOffer = false;
let isSettingRemoteAnswerPending = false;
/** @type {RTCIceCandidateInit[]} */
let pendingIceCandidates = [];
/** @type {number | null} */
let signalPollTimer = null;
/** @type {number | null} */
let iceStatsTimer = null;
let afterSeq = 0;
let isSignalingActive = false;

let doHttpCalls = 0;
let dcTxFrames = 0;
let dcRxFrames = 0;
let deltaBytesSaved = 0;
let deltaSyncCount = 0;
let lastServerTaskStorage = 0;
/** @type {string[]} */
let lastSqliteTables = [];
let conflictDrillSeq = 0;
let loggedActiveIceKey = "";

/** @type {import("./lib/ice-stats.d.ts").IceTelemetrySummary} */
let lastIceTelemetry = summarizeIceStats(null);

/** @type {(() => void) | null} */
let releaseCoordinatorLock = null;
let lockStatusText = "Unlocked";
/** @type {"neutral" | "held" | "contended"} */
let lockStatusMode = "neutral";

/** @type {Promise<IDBDatabase> | null} */
let cachedDbPromise = null;

/** @type {((taskId: string) => void) | null} */
let pendingPartitionArmResolver = null;
/** @type {number | null} */
let pendingPartitionReconnectTimer = null;

/** @type {string[]} */
const wireLines = [];

/** @type {import("./lib/swarm-flow.d.ts").FlowState} */
let flowState = createFlowState();
/** @type {import("./lib/swarm-flow.d.ts").FlowStepId} */
let selectedFlowStep = "handshake";
let guardStatusText = "Not probed";
let drillStatusText = "Not run";
/** @type {string | null} */
let openNoteTaskId = null;
/** @type {Map<string, string>} */
const noteDrafts = new Map();
/** @type {Set<string>} */
const flashTaskIds = new Set();
/** @type {((taskId: string) => void) | null} */
let pendingFieldRunResolver = null;
let lifecycleDemoSeq = 0;
let activeDemo = false;
const LIFECYCLE_DEMO_TASKS = [
  { title: "Roll back fra-03 config push", role: "executor", note: "Rollback done; 502 rate back under 0.1%" },
  { title: "Check CDN purge on /checkout assets", role: "verifier", note: "Purge confirmed in 3 POPs, cache HIT restored" },
  { title: "Page on-call DBA about replica lag", role: "triage", note: "Replica lag 4s, DBA acknowledged" },
];

/**
 * @template {HTMLElement} T
 * @param {string} id
 * @returns {T | null}
 */
function byId(id) {
  return /** @type {T | null} */ (document.getElementById(id));
}

// DOM References
const el = {
  embedFullscreenLink: byId("embed-fullscreen-link"),
  roomForm: byId("room-form"),
  roomInput: /** @type {HTMLInputElement | null} */ (document.getElementById("room-input")),
  iceMode: /** @type {HTMLSelectElement | null} */ (document.getElementById("ice-mode")),
  btnDemoConnect: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-demo-connect")),
  btnDemoLifecycle: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-demo-lifecycle")),
  btnDemoOffline: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-demo-offline")),
  btnDemoProof: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-demo-proof")),
  demoStatus: byId("demo-status"),
  flowTrack: byId("flow-track"),
  flowInspectorTitle: byId("flow-inspector-title"),
  flowInspectorState: byId("flow-inspector-state"),
  flowInspectorSummary: byId("flow-inspector-summary"),
  flowInspectorReadout: byId("flow-inspector-readout"),
  boardSyncNote: byId("board-sync-note"),
  btnLoadScenario: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-load-scenario")),
  btnShareRoom: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-share-room")),
  shareRoomUrl: byId("share-room-url"),
  btnCopyRoomUrl: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-copy-room-url")),
  copyFeedback: byId("copy-feedback"),
  btnTest422: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-test-422")),
  btnCheckDo: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-check-do")),
  btnClearSignals: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-clear-signals")),
  doVerifyBadge: byId("do-verify-badge"),
  guardVerifyBadge: byId("guard-verify-badge"),
  pairedDigestMatch: byId("paired-digest-match"),
  conflictVerifyBadge: byId("conflict-verify-badge"),
  peerKicker: byId("peer-kicker"),
  peerHeading: byId("peer-heading"),
  connStatus: byId("conn-status"),
  peerDigest: byId("peer-digest"),
  peerClock: byId("peer-clock"),
  peerOpsCount: byId("peer-ops-count"),
  lockBadge: byId("lock-badge"),
  idbCount: byId("idb-count"),
  dcStats: byId("dc-stats"),
  remoteDigest: byId("remote-digest"),
  iceStats: byId("ice-stats"),
  deltaStats: byId("delta-stats"),
  btnConnect: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-connect")),
  btnDisconnect: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-disconnect")),
  btnAcquireLock: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-acquire-lock")),
  btnReleaseLock: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-release-lock")),
  btnSyncFull: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-sync-full")),
  btnClearIdb: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-clear-idb")),
  taskForm: /** @type {HTMLFormElement | null} */ (document.getElementById("task-form")),
  taskTitle: /** @type {HTMLInputElement | null} */ (document.getElementById("task-title")),
  taskRole: /** @type {HTMLSelectElement | null} */ (document.getElementById("task-role")),
  relayBoard: byId("relay-board"),
  taskAnnouncer: byId("task-announcer"),
  tombstoneSummary: byId("tombstone-summary"),
  btnMountPeerB: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-mount-peer-b")),
  btnUnmountPeerB: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-unmount-peer-b")),
  pairedNote: byId("paired-note"),
  peerBContainer: byId("peer-b-container"),
  wireLog: byId("wire-log"),
  wireMetrics: byId("wire-metrics"),
  btnClearWire: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-clear-wire")),
  crdtJsonView: byId("crdt-json-view"),
  storageLocksView: byId("storage-locks-view"),
  btnRefreshStorage: /** @type {HTMLButtonElement | null} */ (document.getElementById("btn-refresh-storage")),
  wireDetailsLive: /** @type {HTMLDetailsElement | null} */ (document.getElementById("wire-details-live")),
  wireDetailsLocks: /** @type {HTMLDetailsElement | null} */ (document.getElementById("wire-details-locks")),
  archDoStatus: byId("arch-do-status"),
  archP2pLink: byId("arch-p2p-link"),
  archP2pState: byId("arch-p2p-state"),
};

/**
 * Update local CRDT state and recompute its SHA-256 digest once per transition.
 * @param {import("./lib/crdt-log.d.ts").CrdtState} nextState
 */
function setLocalState(nextState) {
  localState = nextState;
  currentLocalDigest = computeLogDigest(localState);
}

function nowStamp() {
  return new Date().toISOString().slice(11, 23);
}

/**
 * @param {string} channel
 * @param {string} message
 */
function logWire(channel, message) {
  const line = `[${nowStamp()}] [${localPeerId}] [${channel}] ${message}`;
  wireLines.push(line);
  if (wireLines.length > 180) {
    wireLines.shift();
  }
  if (el.wireLog) {
    highlightElement(el.wireLog, wireLines.join("\n"), "wire");
    if (el.wireLog.parentElement) {
      el.wireLog.parentElement.scrollTop = el.wireLog.parentElement.scrollHeight;
    }
  }
  updateWireMetrics();
}

function updateWireMetrics() {
  if (el.wireMetrics) {
    el.wireMetrics.textContent = `DO HTTP Calls: ${doHttpCalls} · RTCDataChannel Frames: ${
      dcTxFrames + dcRxFrames
    } (${dcTxFrames} tx / ${dcRxFrames} rx) · Server Task Rows: ${lastServerTaskStorage}`;
  }
  if (el.dcStats) {
    el.dcStats.textContent = `${dcTxFrames} tx / ${dcRxFrames} rx`;
  }
  if (el.deltaStats) {
    el.deltaStats.textContent =
      deltaSyncCount > 0
        ? `${deltaBytesSaved} B saved (${deltaSyncCount} delta${deltaSyncCount === 1 ? "" : "s"})`
        : "0 B saved";
  }
}

/**
 * @param {string | null | undefined} hex
 * @returns {string}
 */
function shortHex(hex) {
  if (!hex || typeof hex !== "string") return "—";
  return `${hex.slice(0, 12)}…${hex.slice(-6)}`;
}

/**
 * @param {string} [roomId]
 * @param {string} [peerId]
 */
function partitionKey(roomId = currentRoomId, peerId = localPeerId) {
  return `${roomId}::${peerId}`;
}

// ---------------- Embed Mode & ResizeObserver Height Bridge ----------------

function setupEmbedHeightBridge() {
  if (!isOuterEmbed) return;

  if (el.embedFullscreenLink instanceof HTMLAnchorElement) {
    const standaloneUrl = new URL(window.location.href);
    standaloneUrl.searchParams.delete("embed");
    el.embedFullscreenLink.href = standaloneUrl.toString();
  }

  if (window.self === window.top) return;

  let scheduled = false;
  let lastPostedHeight = 0;

  const postHeight = () => {
    scheduled = false;
    const measured = Math.ceil(
      Math.max(
        document.documentElement.scrollHeight,
        document.body ? document.body.scrollHeight : 0
      )
    );
    if (measured <= 0 || measured === lastPostedHeight) return;
    lastPostedHeight = measured;
    window.parent.postMessage(
      {
        type: "aifocus:lab-height",
        height: measured,
      },
      "*"
    );
  };

  const schedulePost = () => {
    if (scheduled) return;
    scheduled = true;
    window.requestAnimationFrame(postHeight);
  };

  if (typeof ResizeObserver === "function" && document.body) {
    const observer = new ResizeObserver(schedulePost);
    observer.observe(document.body);
  }
  window.addEventListener("load", schedulePost);
  window.addEventListener("resize", schedulePost);
  schedulePost();
}

// ---------------- IndexedDB (swarm_crdt_db) ----------------

/**
 * Reuse a single IndexedDB connection per peer context.
 * @returns {Promise<IDBDatabase>}
 */
function openSwarmDb() {
  if (cachedDbPromise) {
    return cachedDbPromise;
  }
  cachedDbPromise = new Promise((resolve, reject) => {
    if (!("indexedDB" in window)) {
      cachedDbPromise = null;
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
    request.onsuccess = () => {
      const db = request.result;
      db.onversionchange = () => {
        db.close();
        cachedDbPromise = null;
      };
      db.onclose = () => {
        cachedDbPromise = null;
      };
      resolve(db);
    };
    request.onerror = () => {
      cachedDbPromise = null;
      reject(request.error || new Error("Failed to open IndexedDB"));
    };
  });
  return cachedDbPromise;
}

function closeCachedDb() {
  if (!cachedDbPromise) return;
  const pending = cachedDbPromise;
  cachedDbPromise = null;
  void pending.then((db) => db.close()).catch(() => {});
}

async function loadPersistedState() {
  try {
    const db = await openSwarmDb();
    const key = partitionKey();
    /** @type {{ state?: import("./lib/crdt-log.d.ts").CrdtState } | null} */
    const record = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_LOGS, "readonly");
      const store = tx.objectStore(STORE_LOGS);
      const req = store.get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => reject(req.error);
    });
    if (record && record.state && Array.isArray(record.state.ops)) {
      setLocalState(mergeCrdtStates(createCrdtState(), record.state));
      logWire(
        "IndexedDB",
        `Loaded ${localState.ops.length} CRDT ops from swarm_crdt_db (${key})`
      );
    } else {
      setLocalState(createCrdtState());
    }
  } catch (err) {
    setLocalState(createCrdtState());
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
        digest: currentLocalDigest,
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

      tx.oncomplete = () => resolve(undefined);
      tx.onerror = () => reject(tx.error);
    });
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
      tx.oncomplete = () => resolve(undefined);
      tx.onerror = () => reject(tx.error);
    });
  } catch {
    // Ignore storage unavailability
  }
  setLocalState(createCrdtState());
  remoteReportedDigest = null;
  remoteReportedClock = 0;
  logWire("IndexedDB", `Cleared partition ${key} in swarm_crdt_db`);
  renderAll();
  await refreshStorageAndLocksView();
}

async function readAllDbEntriesForRoom() {
  try {
    const db = await openSwarmDb();
    /** @type {Array<{ partitionKey: string, roomId: string, state?: { ops?: unknown[], clock?: number }, digest?: string, updatedAt: number }>} */
    const logs = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_LOGS, "readonly");
      const req = tx.objectStore(STORE_LOGS).getAll();
      req.onsuccess = () => resolve(req.result || []);
      req.onerror = () => reject(req.error);
    });
    /** @type {Array<{ partitionKey: string, roomId: string, taskId: string, title: string, status: string, removed: boolean, lamport: number }>} */
    const tasks = await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_TASKS, "readonly");
      const req = tx.objectStore(STORE_TASKS).getAll();
      req.onsuccess = () => resolve(req.result || []);
      req.onerror = () => reject(req.error);
    });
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
    void navigator.locks.request(lockName(), { ifAvailable: true }, async (lock) => {
      if (!lock) {
        lockStatusText = `Contended (${lockName()} held by other peer)`;
        lockStatusMode = "contended";
        logWire("WebLocks", `ifAvailable=true returned null — ${lockName()} already held`);
        sendDataChannelFrame({
          kind: "lock:notice",
          peerId: localPeerId,
          lockName: lockName(),
          held: false,
          contended: true,
        });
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
          releaseResolve(undefined);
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
  /** @type {Record<string, unknown>} */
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
        iceTelemetry: lastIceTelemetry,
        doSqlite: {
          tables: lastSqliteTables,
          serverTaskStorage: lastServerTaskStorage,
        },
        indexedDB: dbSnapshot,
      },
      null,
      2
    ),
    "json"
  );
}

// ---------------- ICE getStats() Telemetry ----------------

async function collectIceStats() {
  const pc = peerConnection;
  if (!pc || typeof pc.getStats !== "function") {
    lastIceTelemetry = summarizeIceStats(null);
    if (el.iceStats) {
      el.iceStats.textContent = lastIceTelemetry.summary;
    }
    return lastIceTelemetry;
  }

  try {
    const report = await pc.getStats();
    // Guard against stale pc after closePeerConnection()
    if (pc !== peerConnection) return lastIceTelemetry;
    const summary = summarizeIceStats(
      /** @type {Iterable<Record<string, unknown>>} */ (/** @type {unknown} */ (report.values()))
    );
    lastIceTelemetry = summary;
    if (el.iceStats) {
      el.iceStats.textContent = summary.summary;
    }
    if (summary.hasActivePair) {
      const pairKey = `${summary.localCandidateType}:${summary.remoteCandidateType}:${summary.protocol}`;
      if (pairKey !== loggedActiveIceKey) {
        loggedActiveIceKey = pairKey;
        logWire(
          "ICE Stats",
          `pc.getStats() active pair: ${summary.summary} (gathered local: host=${summary.gatheredLocalTypes.host}, srflx=${summary.gatheredLocalTypes.srflx}, relay=${summary.gatheredLocalTypes.relay})`
        );
      }
    }
    return summary;
  } catch (err) {
    logWire(
      "ICE Stats",
      `getStats() error: ${err instanceof Error ? err.message : String(err)}`
    );
    return lastIceTelemetry;
  }
}

function stopIceStatsPolling() {
  if (iceStatsTimer !== null) {
    window.clearInterval(iceStatsTimer);
    iceStatsTimer = null;
  }
}

/**
 * @param {number} epoch
 */
function startIceStatsPolling(epoch) {
  stopIceStatsPolling();
  void collectIceStats();
  iceStatsTimer = window.setInterval(() => {
    if (epoch !== connectionEpoch || !peerConnection) {
      stopIceStatsPolling();
      return;
    }
    void collectIceStats();
  }, ICE_STATS_POLL_MS);
}

// ---------------- Rendering (DOM API only) ----------------

/**
 * @param {HTMLElement | null} element
 * @param {string} text
 * @param {"neutral" | "signaling" | "ok" | "warn" | "danger"} variant
 */
function setStatusPill(element, text, variant) {
  if (!element) return;
  element.textContent = text;
  element.className = `status-pill status-${variant}`;
}

function renderTelemetry() {
  const digest = currentLocalDigest;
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
  if (el.remoteDigest) {
    el.remoteDigest.textContent = remoteReportedDigest ? shortHex(remoteReportedDigest) : "—";
    if (remoteReportedDigest) {
      el.remoteDigest.title = remoteReportedDigest;
    }
  }
  if (el.iceStats) {
    el.iceStats.textContent = lastIceTelemetry.summary;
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
          vectorClock: computeVectorClock(localState),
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
  renderBoardSyncNote();
  renderFlowInspector();
}

/**
 * Emit the CRDT op for a RelayDesk card button.
 * @param {"claim" | "note" | "complete" | "remove"} action
 * @param {import("./lib/crdt-log.d.ts").CrdtTaskView} task
 * @param {string} [noteText]
 */
function handleBoardAction(action, task, noteText) {
  if (action === "claim") {
    void emitLocalOperation(relayOps.claim(task.taskId, localPeerId));
  } else if (action === "note") {
    const text = cleanText(noteText);
    if (!text) return;
    openNoteTaskId = null;
    void emitLocalOperation(relayOps.note(task.taskId, text));
  } else if (action === "complete") {
    void emitLocalOperation(relayOps.complete(task.taskId, task.assignee || localPeerId));
  } else if (action === "remove") {
    if (openNoteTaskId === task.taskId) openNoteTaskId = null;
    void emitLocalOperation(relayOps.remove(task.taskId));
  }
}

function renderTaskList() {
  if (!el.relayBoard) return;
  const board = renderRelayBoard(el.relayBoard, localState, {
    localPeerId,
    onAction: handleBoardAction,
    openNoteTaskId,
    noteDrafts,
    showMeta: true,
    removeLabel: "Delete",
    flashTaskIds,
    onToggleNote: (taskId) => {
      openNoteTaskId = taskId;
      renderTaskList();
    },
  });
  flashTaskIds.clear();
  const counts = laneCounts(board);
  if (el.tombstoneSummary) {
    el.tombstoneSummary.textContent = `${counts.tombstones} deleted (tombstone${counts.tombstones === 1 ? "" : "s"})`;
  }
  if (el.taskAnnouncer) {
    el.taskAnnouncer.textContent = `Board: ${counts.queued} queued, ${counts.claimed} claimed, ${counts.done} done.`;
  }
}

// ---------------- 5-Step Flow Diagram (#swarm-flow) ----------------

/**
 * @returns {Partial<import("./lib/swarm-flow.d.ts").FlowSnapshot>}
 */
function buildFlowSnapshot() {
  const counts = laneCounts(groupTasksByLane(localState));
  const dcOpen = Boolean(dataChannel && dataChannel.readyState === "open");
  return {
    signalingState: dcOpen ? "Stopped (P2P open)" : isSignalingActive ? "Polling DO for SDP/ICE" : "Idle",
    doHttpCalls: doHttpCalls,
    guardStatus: guardStatusText,
    sqliteTables: lastSqliteTables,
    serverTaskRows: lastServerTaskStorage,
    channelState: dataChannel ? dataChannel.readyState : "closed",
    icePair: lastIceTelemetry.summary,
    txFrames: dcTxFrames,
    rxFrames: dcRxFrames,
    opsCount: localState.ops.length,
    clock: localState.clock,
    queuedCount: counts.queued,
    claimedCount: counts.claimed,
    doneCount: counts.done,
    idbRecords: `${Object.keys(localState.tasks || {}).length} records`,
    localDigest: shortHex(currentLocalDigest),
    remoteDigest: remoteReportedDigest ? shortHex(remoteReportedDigest) : "—",
    digestsMatch: Boolean(remoteReportedDigest && remoteReportedDigest === currentLocalDigest),
    vectorClock: JSON.stringify(computeVectorClock(localState)),
    deltaSummary:
      deltaSyncCount > 0
        ? `${deltaBytesSaved} B saved over ${deltaSyncCount} delta${deltaSyncCount === 1 ? "" : "s"}`
        : "0 B saved",
    tombstones: counts.tombstones,
    drillStatus: drillStatusText,
  };
}

function renderFlowInspector() {
  const step = getFlowStep(selectedFlowStep);
  if (!step) return;
  const stepState = flowState.steps[step.id];
  if (el.flowInspectorTitle) {
    el.flowInspectorTitle.textContent = `Step ${step.number} · ${step.title}`;
  }
  if (el.flowInspectorState) {
    const label = flowStepStatusLabel(stepState);
    const variant = stepState.active ? "signaling" : stepState.status === "pass" ? "ok" : stepState.status === "warn" ? "warn" : "neutral";
    setStatusPill(el.flowInspectorState, label, variant);
  }
  if (el.flowInspectorSummary) {
    el.flowInspectorSummary.textContent = step.summary;
  }
  if (el.flowInspectorReadout) {
    const fragment = document.createDocumentFragment();
    for (const row of buildStepReadout(step.id, buildFlowSnapshot())) {
      const item = document.createElement("div");
      item.className = "flow-readout-item";
      const dt = document.createElement("dt");
      dt.textContent = row.label;
      const dd = document.createElement("dd");
      dd.textContent = row.value;
      item.appendChild(dt);
      item.appendChild(dd);
      fragment.appendChild(item);
    }
    el.flowInspectorReadout.replaceChildren(fragment);
  }
}

function renderFlow() {
  if (!el.flowTrack) return;
  for (const id of FLOW_STEP_IDS) {
    const li = el.flowTrack.querySelector(`li.flow-step[data-step="${id}"]`);
    const stepState = flowState.steps[id];
    if (li) {
      li.classList.remove("is-active", "is-pass", "is-warn");
      li.classList.add(...flowStepClasses(stepState));
      const label = li.querySelector(".flow-state");
      if (label) label.textContent = flowStepStatusLabel(stepState);
    }
    const btn = el.flowTrack.querySelector(`button.flow-step-btn[data-step="${id}"]`);
    if (btn) btn.setAttribute("aria-pressed", String(id === selectedFlowStep));
  }
  renderFlowInspector();
}

/**
 * Highlight the diagram steps for one workbench action.
 * @param {import("./lib/swarm-flow.d.ts").FlowAction} action
 * @param {import("./lib/swarm-flow.d.ts").FlowPhase} phase
 * @param {ReadonlyArray<import("./lib/swarm-flow.d.ts").FlowStepId>} [onlySteps]
 */
function flowMark(action, phase, onlySteps) {
  if (isPeerEmbed || !el.flowTrack) return;
  flowState = reduceFlowState(flowState, action, phase, onlySteps);
  if (flowState.focusStep) {
    selectedFlowStep = flowState.focusStep;
  }
  renderFlow();
}

/**
 * @param {string} message
 * @param {"neutral" | "pass" | "warn"} [tone]
 */
function setDemoStatus(message, tone = "neutral") {
  if (!el.demoStatus) return;
  el.demoStatus.textContent = message;
  el.demoStatus.classList.toggle("is-pass", tone === "pass");
  el.demoStatus.classList.toggle("is-warn", tone === "warn");
}

function renderBoardSyncNote() {
  if (!el.boardSyncNote) return;
  const dcOpen = Boolean(dataChannel && dataChannel.readyState === "open");
  const match = Boolean(dcOpen && remoteReportedDigest && remoteReportedDigest === currentLocalDigest);
  const linkText = dcOpen ? (match ? "In sync with peer ✓" : "Syncing over P2P…") : "Not connected";
  el.boardSyncNote.textContent = `${linkText} · digest ${shortHex(currentLocalDigest)} · ${localState.ops.length} ops · Lamport ${localState.clock}`;
  el.boardSyncNote.classList.toggle("is-match", match);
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

  if (el.archP2pLink) {
    el.archP2pLink.classList.toggle("is-disconnected", !dcOpen);
  }
  if (el.archP2pState) {
    el.archP2pState.textContent = dcOpen
      ? "P2P OPEN · Server Off-Path"
      : isSignalingActive
      ? "Negotiating SDP / ICE…"
      : "Awaiting Handshake";
  }
  if (el.archDoStatus) {
    el.archDoStatus.textContent = dcOpen
      ? `Signaling Idle · ${lastServerTaskStorage} task rows`
      : "Signaling Plane: Ephemeral Relay Only";
  }
  renderBoardSyncNote();
}

function renderAll() {
  renderTelemetry();
  renderTaskList();
  updateConnectionVisuals();
}

// ---------------- CRDT Operation & Vector-Clock Delta Sync ----------------

/**
 * @param {Record<string, unknown>} frame
 * @returns {boolean}
 */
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

function sendVectorClockHello() {
  const vectorClock = computeVectorClock(localState);
  const sent = sendDataChannelFrame({
    kind: "crdt:hello",
    peerId: localPeerId,
    vectorClock,
    digest: currentLocalDigest,
    clock: localState.clock,
    opsCount: localState.ops.length,
  });
  if (sent) {
    logWire(
      "RTCDataChannel TX",
      `Sent vector-clock hello (${JSON.stringify(vectorClock)}) · digest=${shortHex(currentLocalDigest)}`
    );
  }
  return sent;
}

/**
 * Light the diagram step for a CRDT op (local or remote) outside scripted demos.
 * Ops that could not be sent yet (offline) stay "Running" until a peer receives them.
 * @param {string} op
 * @param {boolean} [delivered]
 */
function flowForOp(op, delivered = true) {
  if (activeDemo) return;
  const action = flowActionForOp(op);
  if (!action) return;
  const settles = action === "enqueue" || action === "complete";
  flowMark(action, settles && delivered ? "pass" : "start");
}

/**
 * @param {{ op: string, payload: Record<string, unknown>, explicitLamport?: number }} input
 */
async function emitLocalOperation({ op, payload, explicitLamport }) {
  const opId = `${localPeerId}-${Date.now().toString(36)}-${crypto.randomUUID().slice(0, 6)}`;
  const lamport =
    typeof explicitLamport === "number" && Number.isFinite(explicitLamport)
      ? Math.floor(explicitLamport)
      : localState.clock + 1;

  setLocalState(
    appendOperation(localState, {
      id: opId,
      peerId: localPeerId,
      lamport,
      op,
      payload,
    })
  );

  await persistLocalState();
  const digest = currentLocalDigest;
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
        sent ? "" : " [offline — queued in IndexedDB until P2P reconnects]"
      }`
    );
  }

  flowForOp(op, Boolean(dataChannel && dataChannel.readyState === "open"));
  renderAll();
  await refreshStorageAndLocksView();
}

/**
 * Execute Peer B's offline side of the true partition conflict drill (triggered
 * exclusively via RTCDataChannel before disconnecting — zero postMessage bridge).
 * @param {{ taskId: string, conflictLamport: number, reconnectDelayMs: number }} drill
 */
function executePeerBOfflinePartitionDrill(drill) {
  if (pendingPartitionReconnectTimer !== null) {
    window.clearTimeout(pendingPartitionReconnectTimer);
    pendingPartitionReconnectTimer = null;
  }

  sendDataChannelFrame({
    kind: "drill:partition-armed",
    peerId: localPeerId,
    taskId: drill.taskId,
    conflictLamport: drill.conflictLamport,
  });

  logWire(
    "LWW Drill",
    `Armed offline partition for ${drill.taskId} @L${drill.conflictLamport}; tearing down P2P link…`
  );

  window.setTimeout(() => {
    void (async () => {
      closePeerConnection();
      logWire(
        "LWW Drill",
        `P2P partitioned (OFFLINE). Writing local claim on ${drill.taskId} @L${drill.conflictLamport}…`
      );
      await emitLocalOperation({
        op: "claim",
        explicitLamport: drill.conflictLamport,
        payload: {
          taskId: drill.taskId,
          assignee: localPeerId,
        },
      });
    })();
  }, 80);

  pendingPartitionReconnectTimer = window.setTimeout(() => {
    pendingPartitionReconnectTimer = null;
    logWire(
      "LWW Drill",
      `Partition window ended. Reconnecting via SwarmSignaling DO for vector-clock delta merge…`
    );
    void startPeerConnection({ resetSeq: true });
  }, drill.reconnectDelayMs);
}

/**
 * @param {unknown} rawData
 */
async function handleIncomingDataChannelMessage(rawData) {
  /** @type {Record<string, any>} */
  let msg;
  try {
    msg = JSON.parse(String(rawData));
  } catch {
    return;
  }
  if (!msg || typeof msg !== "object") return;

  dcRxFrames += 1;

  if (msg.kind === "crdt:hello") {
    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : remoteReportedDigest;
    remoteReportedClock = typeof msg.clock === "number" ? msg.clock : remoteReportedClock;

    const remoteClock =
      msg.vectorClock && typeof msg.vectorClock === "object" ? msg.vectorClock : {};
    const delta = computeDeltaOps(localState, remoteClock);

    if (delta.ops.length > 0) {
      deltaBytesSaved += delta.savedBytes;
      deltaSyncCount += 1;
      sendDataChannelFrame({
        kind: "crdt:delta",
        peerId: localPeerId,
        ops: delta.ops,
        clock: localState.clock,
        digest: currentLocalDigest,
        fullBytes: delta.fullBytes,
        deltaBytes: delta.deltaBytes,
        savedBytes: delta.savedBytes,
      });
      logWire(
        "RTCDataChannel TX",
        `Sent vector-clock delta (${delta.deltaOpsCount}/${delta.fullOpsCount} ops · ${delta.deltaBytes}B vs ${delta.fullBytes}B full · saved ${delta.savedBytes}B)`
      );
    } else if (typeof msg.digest === "string" && msg.digest !== currentLocalDigest) {
      sendDataChannelFrame({
        kind: "crdt:sync",
        peerId: localPeerId,
        state: localState,
        digest: currentLocalDigest,
      });
      logWire(
        "RTCDataChannel TX",
        `Sent fallback CRDT sync (${localState.ops.length} ops) after digest mismatch`
      );
    } else {
      sendDataChannelFrame({
        kind: "crdt:ack",
        peerId: localPeerId,
        digest: currentLocalDigest,
        clock: localState.clock,
        opsCount: localState.ops.length,
      });
      logWire(
        "RTCDataChannel RX",
        `Peer ${msg.peerId} vector clock aligned — 0 delta ops needed`
      );
    }
    renderTelemetry();
    return;
  }

  if (msg.kind === "crdt:delta" && Array.isArray(msg.ops)) {
    const beforeDigest = currentLocalDigest;
    /** @type {import("./lib/crdt-log.d.ts").CrdtState} */
    const deltaState = {
      version: 1,
      clock: typeof msg.clock === "number" ? msg.clock : localState.clock,
      ops: msg.ops,
      tasks: {},
    };
    setLocalState(mergeCrdtStates(localState, deltaState));
    await persistLocalState();
    for (const deltaOp of msg.ops) {
      if (deltaOp && deltaOp.payload && typeof deltaOp.payload.taskId === "string") {
        flashTaskIds.add(deltaOp.payload.taskId);
      }
    }

    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : currentLocalDigest;
    remoteReportedClock = typeof msg.clock === "number" ? msg.clock : localState.clock;

    const saved = typeof msg.savedBytes === "number" ? msg.savedBytes : 0;
    if (saved > 0) {
      deltaBytesSaved += saved;
      deltaSyncCount += 1;
    }

    logWire(
      "RTCDataChannel RX",
      `Merged delta (${msg.ops.length} ops from ${msg.peerId}, ${msg.deltaBytes ?? "?"}B vs ${
        msg.fullBytes ?? "?"
      }B full) · digest ${shortHex(beforeDigest)} -> ${shortHex(currentLocalDigest)}`
    );

    sendDataChannelFrame({
      kind: "crdt:ack",
      peerId: localPeerId,
      digest: currentLocalDigest,
      clock: localState.clock,
      opsCount: localState.ops.length,
    });

    renderAll();
    await refreshStorageAndLocksView();
    return;
  }

  if (msg.kind === "crdt:op" && msg.op) {
    const beforeDigest = currentLocalDigest;
    const remoteTaskId = msg.op.payload && typeof msg.op.payload.taskId === "string" ? msg.op.payload.taskId : null;
    if (remoteTaskId) flashTaskIds.add(remoteTaskId);
    /** @type {import("./lib/crdt-log.d.ts").CrdtState} */
    const incomingState = {
      version: 1,
      clock: typeof msg.op.lamport === "number" ? msg.op.lamport : 0,
      ops: [msg.op],
      tasks: {},
    };
    setLocalState(mergeCrdtStates(localState, incomingState));
    await persistLocalState();

    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : currentLocalDigest;
    remoteReportedClock = typeof msg.clock === "number" ? msg.clock : localState.clock;

    logWire(
      "RTCDataChannel RX",
      `Merged op ${msg.op.id} (${msg.op.op} @L${msg.op.lamport} from ${msg.op.peerId}) · digest ${shortHex(
        beforeDigest
      )} -> ${shortHex(currentLocalDigest)}`
    );

    sendDataChannelFrame({
      kind: "crdt:ack",
      peerId: localPeerId,
      digest: currentLocalDigest,
      clock: localState.clock,
      opsCount: localState.ops.length,
    });

    if (typeof msg.op.op === "string") flowForOp(msg.op.op);
    renderAll();
    await refreshStorageAndLocksView();
    return;
  }

  if (msg.kind === "crdt:sync" && msg.state) {
    setLocalState(mergeCrdtStates(localState, msg.state));
    await persistLocalState();

    remoteReportedDigest = typeof msg.digest === "string" ? msg.digest : null;
    remoteReportedClock = msg.state?.clock || 0;

    logWire(
      "RTCDataChannel RX",
      `Merged fallback CRDT sync (${msg.state.ops?.length ?? 0} ops from ${msg.peerId}) · digest=${shortHex(
        currentLocalDigest
      )}`
    );

    sendDataChannelFrame({
      kind: "crdt:ack",
      peerId: localPeerId,
      digest: currentLocalDigest,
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

  if (msg.kind === "drill:partition-arm" && typeof msg.taskId === "string") {
    const conflictLamport =
      typeof msg.conflictLamport === "number" ? msg.conflictLamport : localState.clock + 1;
    const reconnectDelayMs =
      typeof msg.reconnectDelayMs === "number" ? msg.reconnectDelayMs : 1250;
    executePeerBOfflinePartitionDrill({
      taskId: msg.taskId,
      conflictLamport,
      reconnectDelayMs,
    });
    return;
  }

  if (msg.kind === "drill:partition-armed" && typeof msg.taskId === "string") {
    if (pendingPartitionArmResolver) {
      const resolve = pendingPartitionArmResolver;
      pendingPartitionArmResolver = null;
      resolve(msg.taskId);
    }
    return;
  }

  if (msg.kind === "demo:field-run" && typeof msg.taskId === "string") {
    void runFieldAgentScript(msg.taskId, typeof msg.note === "string" ? msg.note : "Finding logged");
    return;
  }

  if (msg.kind === "demo:field-done" && typeof msg.taskId === "string") {
    if (pendingFieldRunResolver) {
      const resolve = pendingFieldRunResolver;
      pendingFieldRunResolver = null;
      resolve(msg.taskId);
    }
    return;
  }

  if (msg.kind === "lock:probe") {
    logWire("RTCDataChannel RX", `Received Web Lock contention probe from ${msg.peerId}`);
    void acquireCoordinatorLock();
    return;
  }

  if (msg.kind === "lock:notice") {
    const stateDesc = msg.contended
      ? "observed contention on"
      : msg.held
      ? "acquired"
      : "released";
    logWire("RTCDataChannel RX", `Peer ${msg.peerId} ${stateDesc} Web Lock ${msg.lockName}`);
    updateWireMetrics();
    await refreshStorageAndLocksView();
  }
}

// ---------------- Ephemeral Durable Object Signaling + WebRTC ----------------

/**
 * @param {Record<string, unknown>} body
 */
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

/**
 * Start or resume Durable Object signal polling without ever leaking duplicate timers.
 * @param {number} epoch
 */
function startSignalPolling(epoch) {
  if (epoch !== connectionEpoch || !peerConnection) return;
  if (signalPollTimer !== null) {
    window.clearInterval(signalPollTimer);
    signalPollTimer = null;
  }
  isSignalingActive = true;
  updateConnectionVisuals();
  signalPollTimer = window.setInterval(() => {
    if (epoch !== connectionEpoch || !peerConnection || !isSignalingActive) {
      stopSignalPolling();
      return;
    }
    void pollSignalsOnce(epoch);
  }, SIGNAL_POLL_MS);
}

/**
 * @returns {RTCConfiguration}
 */
function getIceConfiguration() {
  const mode = el.iceMode ? el.iceMode.value : "host-plus-stun";
  if (mode === "host-only") {
    return { iceServers: [] };
  }
  return {
    iceServers: [{ urls: "stun:stun.cloudflare.com:3478" }],
  };
}

/**
 * @param {RTCDataChannel} channel
 * @param {number} epoch
 */
function attachDataChannel(channel, epoch) {
  dataChannel = channel;
  dataChannel.onopen = () => {
    if (epoch !== connectionEpoch) return;
    logWire(
      "RTCDataChannel",
      `Channel "${channel.label}" OPEN (server now off data path; stopping DO polling)`
    );
    stopSignalPolling();
    updateConnectionVisuals();
    startIceStatsPolling(epoch);
    sendVectorClockHello();
    flowMark("connect", "pass");
    renderTelemetry();
  };

  dataChannel.onclose = () => {
    if (epoch !== connectionEpoch) return;
    logWire("RTCDataChannel", `Channel "${channel.label}" closed`);
    stopIceStatsPolling();
    flowMark("disconnect", "warn");
    updateConnectionVisuals();
  };

  dataChannel.onerror = (ev) => {
    logWire("RTCDataChannel", `Channel error: ${ev.type}`);
  };

  dataChannel.onmessage = (ev) => {
    void handleIncomingDataChannelMessage(ev.data);
  };
}

/**
 * @param {RTCPeerConnection} pc
 */
async function drainPendingCandidates(pc) {
  while (pendingIceCandidates.length > 0 && pc.remoteDescription) {
    const cand = pendingIceCandidates.shift();
    if (cand) {
      await pc.addIceCandidate(cand);
    }
  }
}

/**
 * @param {{ seq: number, body?: any }} record
 * @param {number} epoch
 */
async function handleSignalingRecord(record, epoch) {
  const pc = peerConnection;
  if (!pc || epoch !== connectionEpoch) return;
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
    if (epoch !== connectionEpoch) return;
    logWire("DO Signaling", `Applied remote ${description.type} (seq=${record.seq})`);

    await drainPendingCandidates(pc);

    if (description.type === "offer") {
      await pc.setLocalDescription();
      if (epoch !== connectionEpoch) return;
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

/**
 * @param {number} epoch
 */
async function pollSignalsOnce(epoch) {
  if (epoch !== connectionEpoch || !peerConnection || !isSignalingActive) return;
  try {
    const data = await fetchSignalsFromDo();
    if (epoch !== connectionEpoch) return;
    if (typeof data.latestSeq === "number" && data.latestSeq > afterSeq) {
      afterSeq = data.latestSeq;
    }
    if (Array.isArray(data.signals)) {
      for (const sig of data.signals) {
        if (epoch !== connectionEpoch) return;
        await handleSignalingRecord(sig, epoch);
      }
    }
  } catch (err) {
    logWire("DO Signaling", `Poll error: ${err instanceof Error ? err.message : String(err)}`);
  }
}

function closePeerConnection() {
  const wasOpen = Boolean(dataChannel && dataChannel.readyState === "open");
  connectionEpoch += 1;
  stopSignalPolling();
  stopIceStatsPolling();
  loggedActiveIceKey = "";
  lastIceTelemetry = summarizeIceStats(null);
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
  if (el.iceStats) {
    el.iceStats.textContent = lastIceTelemetry.summary;
  }
  if (wasOpen) {
    flowMark("disconnect", "warn");
  }
  updateConnectionVisuals();
}

/**
 * @param {{ resetSeq?: boolean }} [options]
 */
async function startPeerConnection({ resetSeq = false } = {}) {
  closePeerConnection();
  const epoch = connectionEpoch;
  if (resetSeq) {
    afterSeq = 0;
  }

  const iceConfig = getIceConfiguration();
  const pc = new RTCPeerConnection(iceConfig);
  peerConnection = pc;
  isSignalingActive = true;
  flowMark("connect", "start");
  updateConnectionVisuals();

  pc.onicecandidate = async ({ candidate }) => {
    if (!candidate || epoch !== connectionEpoch) return;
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
    if (epoch !== connectionEpoch) return;
    try {
      makingOffer = true;
      await pc.setLocalDescription();
      if (epoch !== connectionEpoch) return;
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

  pc.oniceconnectionstatechange = () => {
    if (epoch !== connectionEpoch || pc !== peerConnection) return;
    if (pc.iceConnectionState === "connected" || pc.iceConnectionState === "completed") {
      void collectIceStats();
    }
  };

  pc.onconnectionstatechange = () => {
    if (epoch !== connectionEpoch || pc !== peerConnection) return;
    logWire("WebRTC", `PeerConnection state -> ${pc.connectionState}`);
    if (pc.connectionState === "connected") {
      void collectIceStats();
    } else if (pc.connectionState === "failed" || pc.connectionState === "disconnected") {
      if (dataChannel?.readyState !== "open") {
        startSignalPolling(epoch);
        if (pc.connectionState === "failed" && !isPolitePeer && typeof pc.restartIce === "function") {
          logWire("WebRTC", "Triggering ICE restart and resuming DO signaling poll");
          pc.restartIce();
        }
      }
    }
    updateConnectionVisuals();
  };

  pc.ondatachannel = (event) => {
    if (epoch !== connectionEpoch) return;
    logWire("WebRTC", `Received remote RTCDataChannel "${event.channel.label}"`);
    attachDataChannel(event.channel, epoch);
  };

  // Initiator creates the ordered DataChannel immediately
  if (!isPolitePeer) {
    const channel = pc.createDataChannel("agent-crdt", { ordered: true });
    attachDataChannel(channel, epoch);
    logWire("WebRTC", `Created RTCDataChannel("agent-crdt") in room "${currentRoomId}"`);
  } else {
    logWire("WebRTC", `Listening for Peer A offer in room "${currentRoomId}"`);
  }

  await pollSignalsOnce(epoch);
  if (epoch === connectionEpoch && isSignalingActive && dataChannel?.readyState !== "open") {
    startSignalPolling(epoch);
  }
}

// ---------------- Paired Peer B Iframe Management ----------------

/**
 * @param {boolean} autoconnectFlag
 */
function buildPeerBUrl(autoconnectFlag) {
  const url = new URL(window.location.origin);
  url.searchParams.set("peer", "b");
  url.searchParams.set("room", currentRoomId);
  if (autoconnectFlag) {
    url.searchParams.set("autoconnect", "1");
  }
  return url;
}

/**
 * @returns {HTMLIFrameElement | null}
 */
function getMountedIframe() {
  return /** @type {HTMLIFrameElement | null} */ (document.getElementById("peer-b-frame"));
}

/**
 * @param {{ autoConnectPeerB?: boolean }} [options]
 */
function mountPeerBIframe({ autoConnectPeerB = true } = {}) {
  if (!el.peerBContainer || localPeerId !== "peer-a") return null;

  const iframeUrl = buildPeerBUrl(autoConnectPeerB);
  iframeUrl.searchParams.set("embed", "1");

  const iframe = document.createElement("iframe");
  iframe.id = "peer-b-frame";
  iframe.className = "peer-b-frame";
  iframe.setAttribute("sandbox", "allow-scripts allow-same-origin allow-forms");
  iframe.title = `Field Agent (Peer B) RelayDesk board (${currentRoomId})`;
  iframe.src = iframeUrl.toString();

  el.peerBContainer.replaceChildren(iframe);

  if (el.btnUnmountPeerB) {
    el.btnUnmountPeerB.disabled = false;
  }
  if (el.pairedNote) {
    el.pairedNote.textContent = `Field Agent (Peer B) runs /?peer=b&room=${currentRoomId}&embed=1 in a sandboxed iframe (sandbox="allow-scripts allow-same-origin allow-forms"). Every card, note, and drill frame reaches it over RTCDataChannel.`;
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
  p1.textContent = "Field Agent (Peer B) is not mounted.";
  const p2 = document.createElement("p");
  p2.className = "placeholder-sub";
  p2.textContent =
    "Click 1. Connect Peer A & Peer B (WebRTC) or Mount Peer B to start the second peer.";

  placeholder.appendChild(p1);
  placeholder.appendChild(p2);
  el.peerBContainer.replaceChildren(placeholder);

  if (el.btnUnmountPeerB) {
    el.btnUnmountPeerB.disabled = true;
  }
}

/**
 * @param {number} [timeoutMs]
 * @returns {Promise<boolean>}
 */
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

/**
 * @param {number} [timeoutMs]
 * @returns {Promise<boolean>}
 */
function waitForDigestMatch(timeoutMs = 5000) {
  if (remoteReportedDigest === currentLocalDigest) {
    return Promise.resolve(true);
  }
  return new Promise((resolve) => {
    const start = Date.now();
    const timer = window.setInterval(() => {
      if (remoteReportedDigest === currentLocalDigest) {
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
  flowMark("guard-422", "start");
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
      guardStatusText = `HTTP 422 rejected task payload`;
      flowMark("guard-422", "pass");
      if (el.guardVerifyBadge) {
        setStatusPill(el.guardVerifyBadge, "422 Guard: REJECTED task payload", "ok");
      }
      logWire(
        "DO Guard 422",
        `POST /api/room/${currentRoomId}/signal with "tasks" -> HTTP 422 REJECTED (${detail})`
      );
    } else {
      guardStatusText = `Unexpected HTTP ${res.status}`;
      flowMark("guard-422", "warn");
      if (el.guardVerifyBadge) {
        setStatusPill(el.guardVerifyBadge, `422 Guard: Unexpected HTTP ${res.status}`, "danger");
      }
      logWire(
        "DO Guard 422",
        `POST /api/room/${currentRoomId}/signal returned unexpected HTTP ${res.status} (${detail})`
      );
    }
  } catch (err) {
    guardStatusText = "Probe failed (network)";
    flowMark("guard-422", "warn");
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
  const tables = Array.isArray(status.sqliteTables) ? status.sqliteTables : [];
  lastSqliteTables = tables;
  lastServerTaskStorage =
    typeof status.serverTaskStorage === "number" ? status.serverTaskStorage : 0;

  if (el.doVerifyBadge) {
    const tableLabel = tables.length > 0 ? tables.join(", ") : "none";
    setStatusPill(
      el.doVerifyBadge,
      `DO SQLite [${tableLabel}]: ${lastServerTaskStorage} task rows · ${status.activeSignalCount} signals`,
      lastServerTaskStorage === 0 ? "ok" : "danger"
    );
  }
  logWire(
    "DO Verify",
    `GET /api/room/${currentRoomId}/status -> sqlite_master=[${tables.join(
      ","
    )}], serverTaskStorage=${lastServerTaskStorage}, activeSignals=${status.activeSignalCount}`
  );
  updateConnectionVisuals();
  updateWireMetrics();
  await refreshStorageAndLocksView();
  return status;
}

// ---------------- 4 Guided Demos ----------------

/**
 * @param {number} ms
 */
function sleep(ms) {
  return new Promise((resolve) => window.setTimeout(resolve, ms));
}

/**
 * Demo 1: mount Peer B, handshake through SwarmSignaling, open RTCDataChannel.
 */
async function runStep1SpawnAndConnect() {
  if (dataChannel && dataChannel.readyState === "open") {
    logWire("Demo 1", "Peer A and Peer B are already connected over RTCDataChannel.");
    flowMark("connect", "pass");
    await collectIceStats();
    renderFlowInspector();
    return true;
  }

  setDemoStatus("Demo 1: clearing stale signals, mounting Field Agent (Peer B), swapping SDP/ICE…");
  logWire("Demo 1", `Clearing stale signals and connecting Peer A <-> Peer B in room "${currentRoomId}"…`);
  await clearRoomSignals();
  await startPeerConnection({ resetSeq: true });
  if (!getMountedIframe()) {
    mountPeerBIframe({ autoConnectPeerB: true });
  }

  const opened = await waitForDataChannelOpen(12000);
  if (opened) {
    logWire("Demo 1", "RTCDataChannel open! Server polling stopped — server is now off the data path.");
    await collectIceStats();
    await verifyDurableObjectState();
    setDemoStatus(
      `✓ Demo 1: P2P open after ${doHttpCalls} DO calls; polling stopped. ICE: ${lastIceTelemetry.summary}`,
      "pass"
    );
  } else {
    flowMark("connect", "warn");
    logWire("Demo 1", "Timed out waiting for RTCDataChannel open; check ICE mode or inspect wire log.");
    setDemoStatus("Demo 1 timed out waiting for RTCDataChannel. Try ICE mode \"Host / Loopback Only\" or check the Wire Inspector.", "warn");
  }
  return opened;
}

/**
 * Peer B side of demo 2: claim, add a finding note, complete — each a real CRDT op
 * sent back over RTCDataChannel.
 * @param {string} taskId
 * @param {string} note
 */
async function runFieldAgentScript(taskId, note) {
  logWire("Demo 2", `Field Agent received dispatch run for ${taskId}; claiming…`);
  await sleep(450);
  await emitLocalOperation(relayOps.claim(taskId, localPeerId));
  await sleep(750);
  await emitLocalOperation(relayOps.note(taskId, cleanText(note) || "Finding logged"));
  await sleep(750);
  await emitLocalOperation(relayOps.complete(taskId, localPeerId));
  sendDataChannelFrame({ kind: "demo:field-done", peerId: localPeerId, taskId });
}

/**
 * Demo 2: Dispatch Desk enqueues; Field Agent claims, notes, completes.
 */
async function runLifecycleDemo() {
  const ready = await runStep1SpawnAndConnect();
  if (!ready) {
    setDemoStatus("Demo 2 needs an open P2P link; demo 1 did not connect.", "warn");
    return;
  }
  activeDemo = true;
  try {
    const preset = LIFECYCLE_DEMO_TASKS[lifecycleDemoSeq % LIFECYCLE_DEMO_TASKS.length];
    lifecycleDemoSeq += 1;
    const taskId = makeTaskId("dispatch");

    setDemoStatus(`Demo 2: Dispatch Desk enqueues "${preset.title}" (IndexedDB, clock + 1)…`);
    flowMark("enqueue", "start");
    flashTaskIds.add(taskId);
    await emitLocalOperation(relayOps.enqueue(taskId, preset.title, normalizeRole(preset.role)));
    const synced = await waitForDigestMatch(4000);
    flowMark("enqueue", synced ? "pass" : "warn");
    if (!synced) {
      setDemoStatus("Demo 2: Field Agent did not confirm the enqueue digest in 4s. Inspect the Wire Inspector.", "warn");
      return;
    }

    setDemoStatus(`Demo 2: card synced to ${peerLabel("peer-b")}. It claims, adds a note, and completes…`);
    flowMark("claim", "start");
    const fieldDone = new Promise((resolve) => {
      pendingFieldRunResolver = (ackedTaskId) => resolve(ackedTaskId === taskId);
      window.setTimeout(() => {
        if (pendingFieldRunResolver) {
          pendingFieldRunResolver = null;
          resolve(false);
        }
      }, 9000);
    });
    sendDataChannelFrame({ kind: "demo:field-run", peerId: localPeerId, taskId, note: preset.note });
    const finished = await fieldDone;
    const converged = await waitForDigestMatch(4000);
    const task = localState.tasks[taskId];
    const ok =
      finished &&
      converged &&
      Boolean(task) &&
      task.status === "completed" &&
      task.assignee === "peer-b" &&
      task.notes.length > 0;
    flowMark("complete", ok ? "pass" : "warn");
    if (ok) {
      setDemoStatus(
        `✓ Demo 2: "${preset.title}" went Queued → Claimed (Owned by Field Agent) → note → Done. Both peers: digest ${shortHex(currentLocalDigest)}.`,
        "pass"
      );
      logWire("Demo 2", `Lifecycle complete for ${taskId}; digests match (${shortHex(currentLocalDigest)})`);
    } else {
      setDemoStatus("Demo 2 finished without a matching digest or completed card. Inspect the Wire Inspector.", "warn");
    }
  } finally {
    activeDemo = false;
    renderFlowInspector();
  }
}

/**
 * Demo 3: real offline-partition same-taskId LWW conflict resolution.
 * Arms Peer B over RTCDataChannel (no postMessage shortcut), closes both peer
 * connections, mutates the same taskId at the same Lamport clock on both offline
 * peers, then reconnects and merges via vector-clock delta sync.
 */
async function runStep2OfflinePartitionConflict() {
  const ready = await runStep1SpawnAndConnect();
  if (!ready) {
    setDemoStatus("Demo 3 needs an open P2P link; demo 1 did not connect.", "warn");
    return;
  }
  activeDemo = true;
  try {
    conflictDrillSeq += 1;
    const sharedTaskId = `lww-task-${conflictDrillSeq}`;
    flowMark("offline-conflict", "start");
    drillStatusText = `Seeding ${sharedTaskId}`;
    setDemoStatus(`Demo 3: seeding "Rotate leaked staging API key" (${sharedTaskId}) on both peers…`);

    if (el.conflictVerifyBadge) {
      setStatusPill(el.conflictVerifyBadge, `LWW Drill: Seeding ${sharedTaskId}…`, "signaling");
    }

    await emitLocalOperation(
      relayOps.enqueue(sharedTaskId, `Rotate leaked staging API key (${sharedTaskId})`, "executor")
    );

    await waitForDigestMatch(3500);

    const conflictLamport = Math.max(localState.clock, remoteReportedClock) + 1;
    const armPromise = new Promise((resolve) => {
      pendingPartitionArmResolver = (ackedTaskId) => resolve(ackedTaskId === sharedTaskId);
      window.setTimeout(() => {
        if (pendingPartitionArmResolver) {
          pendingPartitionArmResolver = null;
          resolve(false);
        }
      }, 2500);
    });

    sendDataChannelFrame({
      kind: "drill:partition-arm",
      peerId: localPeerId,
      taskId: sharedTaskId,
      conflictLamport,
      reconnectDelayMs: 1300,
    });

    const armed = await armPromise;
    if (!armed) {
      if (el.conflictVerifyBadge) {
        setStatusPill(el.conflictVerifyBadge, "LWW Drill: Peer B did not ack arm", "warn");
      }
      drillStatusText = "Peer B did not ack arm";
      flowMark("offline-conflict", "warn");
      setDemoStatus("Demo 3: Field Agent did not acknowledge the partition arm frame.", "warn");
      logWire("Demo 3", "Timed out waiting for Peer B partition arm ack over RTCDataChannel.");
      return;
    }

    // Brief delay so Peer B's ack frame finishes cleanly before tearing down the socket
    await sleep(80);

    // True network partition: close local RTCPeerConnection & RTCDataChannel
    closePeerConnection();
    flowMark("offline-conflict", "warn");
    drillStatusText = `Split: Peer A delete vs Peer B claim @L${conflictLamport}`;
    setDemoStatus(`Demo 3: OFFLINE. Dispatch Desk deletes the card while Field Agent claims it, both @L${conflictLamport}…`, "warn");
    if (el.conflictVerifyBadge) {
      setStatusPill(
        el.conflictVerifyBadge,
        `LWW Drill: PARTITIONED — mutating ${sharedTaskId} @L${conflictLamport}`,
        "warn"
      );
    }
    logWire(
      "Demo 3",
      `Network partitioned (P2P closed). Applying offline Peer A remove on ${sharedTaskId} @L${conflictLamport} while Peer B applies offline claim on ${sharedTaskId} @L${conflictLamport}…`
    );

    await emitLocalOperation({
      ...relayOps.remove(sharedTaskId),
      explicitLamport: conflictLamport,
    });
    const offlineDigestA = currentLocalDigest;
    logWire(
      "Demo 3",
      `Offline Peer A state diverged: ${sharedTaskId} removed=true · digest=${shortHex(offlineDigestA)}`
    );

    // Wait inside the offline window so both peers persist their conflicting ops independently
    await sleep(900);

    logWire("Demo 3", "Reconnecting Peer A via SwarmSignaling DO for vector-clock delta reconciliation…");
    await clearRoomSignals();
    await startPeerConnection({ resetSeq: true });

    const reconnected = await waitForDataChannelOpen(12000);
    if (!reconnected) {
      if (el.conflictVerifyBadge) {
        setStatusPill(el.conflictVerifyBadge, "LWW Drill: Reconnect timed out", "danger");
      }
      drillStatusText = "Reconnect timed out";
      flowMark("offline-conflict", "warn");
      setDemoStatus("Demo 3: reconnect timed out. Check the Wire Inspector.", "warn");
      return;
    }

    const converged = await waitForDigestMatch(5000);
    const resolvedTask = localState.tasks[sharedTaskId];
    const claimWon =
      Boolean(resolvedTask) &&
      resolvedTask.removed === false &&
      resolvedTask.status === "claimed" &&
      resolvedTask.assignee === "peer-b";

    if (converged && claimWon) {
      drillStatusText = `Merged: peer-b claim > peer-a delete @L${conflictLamport}`;
      flowMark("offline-conflict", "pass");
      if (el.conflictVerifyBadge) {
        setStatusPill(
          el.conflictVerifyBadge,
          `LWW Converged ✓ (${sharedTaskId}: peer-b claim > peer-a remove @L${conflictLamport})`,
          "ok"
        );
      }
      setDemoStatus(
        `✓ Demo 3: same Lamport clock (${conflictLamport}), peer ID tie-break: Field Agent's claim beats Dispatch Desk's delete. Both peers: digest ${shortHex(currentLocalDigest)}.`,
        "pass"
      );
      logWire(
        "Demo 3",
        `Partition healed! Deterministic LWW tie-break @L${conflictLamport}: peer-b claim > peer-a remove on ${sharedTaskId} · converged digest=${shortHex(
          currentLocalDigest
        )}`
      );
    } else {
      drillStatusText = "Reconnected; inspect log";
      flowMark("offline-conflict", "warn");
      if (el.conflictVerifyBadge) {
        setStatusPill(el.conflictVerifyBadge, "LWW Drill: Reconnected (inspect log)", "warn");
      }
      setDemoStatus("Demo 3 reconnected but digests did not match within 5s. Inspect the Wire Inspector.", "warn");
    }
    await verifyDurableObjectState();
  } finally {
    activeDemo = false;
    renderFlowInspector();
  }
}

/**
 * Demo 4: Web Locks leader lease, 422 signaling guard, live sqlite_master check.
 */
async function runStep3LocksAndStorage() {
  setDemoStatus("Demo 4: acquiring navigator.locks, firing a task payload at the signaling endpoint, reading sqlite_master…");
  const lockHeld = await acquireCoordinatorLock();
  if (dataChannel && dataChannel.readyState === "open") {
    sendDataChannelFrame({
      kind: "lock:probe",
      peerId: localPeerId,
      lockName: lockName(),
    });
    logWire("Demo 4", "Sent lock:probe over RTCDataChannel so Peer B tests ifAvailable:true contention");
  }
  await probeSignalingGuard422();
  const status = await verifyDurableObjectState();
  await refreshStorageAndLocksView();
  const tables = Array.isArray(status?.sqliteTables) ? status.sqliteTables.join(", ") : "unknown";
  const zeroRows = lastServerTaskStorage === 0;
  const guardOk = guardStatusText.startsWith("HTTP 422");
  setDemoStatus(
    `${zeroRows && guardOk ? "✓ " : ""}Demo 4: lock ${lockHeld ? "held by Peer A" : "contended"} · ${guardStatusText} · sqlite_master tables [${tables}] · ${lastServerTaskStorage} server task rows.`,
    zeroRows && guardOk ? "pass" : "warn"
  );
  if (el.wireDetailsLocks) {
    el.wireDetailsLocks.open = true;
  }
}

/**
 * Load the outage war-room preset as four real enqueue ops.
 */
async function loadOutageScenario() {
  if (el.btnLoadScenario) el.btnLoadScenario.disabled = true;
  try {
    for (const card of OUTAGE_SCENARIO) {
      const taskId = makeTaskId("outage");
      flashTaskIds.add(taskId);
      await emitLocalOperation(relayOps.enqueue(taskId, card.title, card.role));
    }
  } finally {
    if (el.btnLoadScenario) el.btnLoadScenario.disabled = false;
  }
}

/**
 * Open any closed <details> that contains the URL fragment target.
 */
function revealHashTarget() {
  const id = decodeURIComponent(window.location.hash.slice(1));
  if (!id) return;
  const target = document.getElementById(id);
  if (!target) return;
  let node = /** @type {HTMLElement | null} */ (target);
  while (node) {
    if (node instanceof HTMLDetailsElement) node.open = true;
    node = node.parentElement;
  }
}

// ---------------- Peer B iframe height bridge ----------------

function setupPeerFrameHeightBridge() {
  if (!isPeerEmbed || window.self === window.top) return;
  let scheduled = false;
  let last = 0;
  const post = () => {
    scheduled = false;
    const height = Math.ceil(document.body ? document.body.scrollHeight : 0);
    if (height <= 0 || Math.abs(height - last) < 2) return;
    last = height;
    window.parent.postMessage({ type: "swarm:peer-height", height }, window.location.origin);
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

function listenForPeerFrameHeight() {
  if (localPeerId !== "peer-a") return;
  window.addEventListener("message", (event) => {
    if (event.origin !== window.location.origin) return;
    const iframe = getMountedIframe();
    if (!iframe || event.source !== iframe.contentWindow) return;
    const data = event.data;
    if (!data || data.type !== "swarm:peer-height" || typeof data.height !== "number") return;
    const clamped = Math.min(1800, Math.max(360, Math.round(data.height)));
    iframe.style.height = `${clamped}px`;
  });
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

/**
 * @param {string} nextRoomRaw
 */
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
      sendVectorClockHello();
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
      const title = cleanText(el.taskTitle ? el.taskTitle.value : "");
      const role = normalizeRole(el.taskRole ? el.taskRole.value : "triage");
      if (!title) return;
      if (el.taskTitle) el.taskTitle.value = "";
      const taskId = makeTaskId("task");
      flashTaskIds.add(taskId);
      void emitLocalOperation(relayOps.enqueue(taskId, title, role));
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

  /**
   * Run a guided demo with all four demo buttons disabled until it finishes.
   * @param {() => Promise<unknown>} runner
   */
  const runDemo = (runner) => {
    const buttons = [el.btnDemoConnect, el.btnDemoLifecycle, el.btnDemoOffline, el.btnDemoProof];
    for (const btn of buttons) if (btn) btn.disabled = true;
    void runner()
      .catch((err) => {
        setDemoStatus(`Demo error: ${err instanceof Error ? err.message : String(err)}`, "warn");
      })
      .finally(() => {
        for (const btn of buttons) if (btn) btn.disabled = false;
      });
  };

  el.btnDemoConnect?.addEventListener("click", () => runDemo(runStep1SpawnAndConnect));
  el.btnDemoLifecycle?.addEventListener("click", () => runDemo(runLifecycleDemo));
  el.btnDemoOffline?.addEventListener("click", () => runDemo(runStep2OfflinePartitionConflict));
  el.btnDemoProof?.addEventListener("click", () => runDemo(runStep3LocksAndStorage));

  el.btnLoadScenario?.addEventListener("click", () => {
    void loadOutageScenario();
  });

  if (el.flowTrack) {
    el.flowTrack.addEventListener("click", (event) => {
      const target = event.target instanceof Element ? event.target.closest("button.flow-step-btn") : null;
      if (!(target instanceof HTMLButtonElement)) return;
      const stepId = target.dataset.step;
      const step = stepId ? getFlowStep(stepId) : null;
      if (!step) return;
      selectedFlowStep = step.id;
      renderFlow();
    });
  }

  window.addEventListener("hashchange", revealHashTarget);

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
      void collectIceStats().then(() => refreshStorageAndLocksView());
    });
  }

  window.addEventListener("beforeunload", () => {
    if (pendingPartitionReconnectTimer !== null) {
      window.clearTimeout(pendingPartitionReconnectTimer);
      pendingPartitionReconnectTimer = null;
    }
    releaseLockNow();
    closePeerConnection();
    closeCachedDb();
  });
}

function highlightStaticCodeBlocks() {
  for (const node of document.querySelectorAll("pre.blueprint-code code")) {
    const codeEl = /** @type {HTMLElement} */ (node);
    const lang = /** @type {import("./lib/syntax-highlight.d.ts").HighlightLanguage} */ (
      codeEl.dataset?.lang || "js"
    );
    highlightElement(codeEl, undefined, lang);
  }
}

async function boot() {
  setupEmbedHeightBridge();
  setupPeerFrameHeightBridge();
  listenForPeerFrameHeight();
  highlightStaticCodeBlocks();
  revealHashTarget();
  if (localPeerId === "peer-b") {
    if (el.peerKicker) {
      el.peerKicker.textContent = isPeerEmbed ? "RELAYDESK · PAIRED IFRAME PEER" : "RELAYDESK · SECOND TAB PEER";
    }
    if (el.peerHeading) {
      el.peerHeading.textContent = peerLabel("peer-b");
    }
    if (!isPeerEmbed && el.peerBContainer) {
      const note = document.createElement("div");
      note.className = "iframe-placeholder";
      const p = document.createElement("p");
      p.textContent = `Running as Field Agent (Peer B) in a standalone tab for room "${currentRoomId}". Keep Dispatch Desk (Peer A) open in Tab 1 and click Connect P2P on both.`;
      note.appendChild(p);
      el.peerBContainer.replaceChildren(note);
      if (el.btnMountPeerB) el.btnMountPeerB.disabled = true;
    }
  }

  updateRoomShareUrl();
  bindEvents();
  await loadPersistedState();
  renderAll();
  renderFlow();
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
