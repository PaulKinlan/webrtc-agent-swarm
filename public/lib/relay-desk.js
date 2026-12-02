/**
 * RelayDesk: pure board model for the zero-server incident & field dispatch board.
 * Projects LWW CRDT task views (public/lib/crdt-log.js) into three lanes
 * (Queued | Claimed (In Progress) | Done) and provides the outage scenario preset.
 * No DOM access, so it runs unchanged in Node tests and browsers.
 */

/** @type {ReadonlyArray<import("./relay-desk.d.ts").RelayLane>} */
export const RELAY_LANES = Object.freeze([
  Object.freeze({ id: "queued", title: "Queued", empty: "No queued dispatch tasks." }),
  Object.freeze({ id: "claimed", title: "Claimed (In Progress)", empty: "Nothing claimed yet." }),
  Object.freeze({ id: "done", title: "Done", empty: "No completed tasks yet." }),
]);

/** @type {ReadonlyArray<import("./relay-desk.d.ts").RelayRole>} */
export const RELAY_ROLES = Object.freeze(["triage", "researcher", "executor", "verifier"]);

/** @type {ReadonlyArray<{ title: string, role: import("./relay-desk.d.ts").RelayRole }>} */
export const OUTAGE_SCENARIO = Object.freeze([
  Object.freeze({ title: "Investigate EU edge 502 spike on /checkout", role: "triage" }),
  Object.freeze({ title: "Verify TLS cert expiry on api.example", role: "verifier" }),
  Object.freeze({ title: "Draft status page update", role: "executor" }),
  Object.freeze({ title: "Capture mobile Safari HAR trace", role: "researcher" }),
]);

/** @type {Readonly<Record<string, string>>} */
export const PEER_LABELS = Object.freeze({
  "peer-a": "Dispatch Desk (Peer A)",
  "peer-b": "Field Agent (Peer B)",
});

/** @type {Readonly<Record<string, string>>} */
export const PEER_SHORT_LABELS = Object.freeze({
  "peer-a": "Dispatch Desk",
  "peer-b": "Field Agent",
});

/**
 * @param {string | null | undefined} peerId
 * @returns {string}
 */
export function peerLabel(peerId) {
  if (!peerId) return "Unassigned";
  return PEER_LABELS[peerId] || peerId;
}

/**
 * @param {string | null | undefined} peerId
 * @returns {string}
 */
export function peerShortLabel(peerId) {
  if (!peerId) return "Unassigned";
  return PEER_SHORT_LABELS[peerId] || peerId;
}

/**
 * Lane for one CRDT task view, or null for tombstoned (deleted) tasks.
 * @param {Pick<import("./crdt-log.d.ts").CrdtTaskView, "status" | "removed"> | null | undefined} task
 * @returns {import("./relay-desk.d.ts").RelayLaneId | null}
 */
export function laneForTask(task) {
  if (!task || task.removed || task.status === "removed") return null;
  if (task.status === "completed") return "done";
  if (task.status === "claimed") return "claimed";
  return "queued";
}

/**
 * "Owned by Field Agent (Peer B)" or "Unclaimed".
 * @param {Pick<import("./crdt-log.d.ts").CrdtTaskView, "assignee" | "status"> | null | undefined} task
 * @returns {string}
 */
export function ownerLabel(task) {
  if (!task || !task.assignee) return "Unclaimed";
  if (task.status === "completed") return `Completed by ${peerLabel(task.assignee)}`;
  return `Owned by ${peerLabel(task.assignee)}`;
}

/**
 * Group the CRDT state's tasks into the three RelayDesk lanes.
 * Cards inside a lane are ordered newest Lamport first, then by taskId.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} state
 * @returns {import("./relay-desk.d.ts").RelayBoard}
 */
export function groupTasksByLane(state) {
  /** @type {import("./relay-desk.d.ts").RelayBoard} */
  const board = { queued: [], claimed: [], done: [], tombstones: 0 };
  const tasks = state && state.tasks ? Object.values(state.tasks) : [];
  for (const task of tasks) {
    const lane = laneForTask(task);
    if (lane === null) {
      board.tombstones += 1;
      continue;
    }
    board[lane].push(task);
  }
  for (const lane of RELAY_LANES) {
    board[lane.id].sort((a, b) => {
      if (a.lamport !== b.lamport) return b.lamport - a.lamport;
      return a.taskId < b.taskId ? -1 : a.taskId > b.taskId ? 1 : 0;
    });
  }
  return board;
}

/**
 * Lane counts used in lane headers and the flow inspector.
 * @param {import("./relay-desk.d.ts").RelayBoard} board
 */
export function laneCounts(board) {
  return {
    queued: board.queued.length,
    claimed: board.claimed.length,
    done: board.done.length,
    tombstones: board.tombstones,
  };
}

/**
 * Which per-card buttons are enabled for a task, from the local peer's view.
 * @param {Pick<import("./crdt-log.d.ts").CrdtTaskView, "status" | "assignee" | "removed">} task
 * @param {string} localPeerId
 * @returns {import("./relay-desk.d.ts").RelayCardActions}
 */
export function cardActions(task, localPeerId) {
  const lane = laneForTask(task);
  return {
    claim: lane === "queued" || (lane === "claimed" && task.assignee !== localPeerId),
    note: lane !== null,
    complete: lane === "queued" || lane === "claimed",
    remove: lane !== null,
  };
}

/**
 * Normalize a role value from a form control.
 * @param {unknown} raw
 * @returns {import("./relay-desk.d.ts").RelayRole}
 */
export function normalizeRole(raw) {
  const value = typeof raw === "string" ? raw.trim().toLowerCase() : "";
  return /** @type {import("./relay-desk.d.ts").RelayRole} */ (
    RELAY_ROLES.includes(/** @type {any} */ (value)) ? value : "triage"
  );
}

/**
 * Validate and trim a task title or note (1-120 chars of visible text).
 * @param {unknown} raw
 * @param {number} [maxLength]
 * @returns {string | null}
 */
export function cleanText(raw, maxLength = 120) {
  if (typeof raw !== "string") return null;
  const trimmed = raw.replace(/\s+/g, " ").trim();
  if (!trimmed) return null;
  return trimmed.slice(0, maxLength);
}

/**
 * Build CRDT op inputs (without id/lamport) for each card action, so both the
 * lab workbench and /app emit identical op shapes.
 */
export const relayOps = Object.freeze({
  /**
   * @param {string} taskId
   * @param {string} title
   * @param {import("./relay-desk.d.ts").RelayRole} role
   */
  enqueue(taskId, title, role) {
    return { op: "enqueue", payload: { taskId, title, role } };
  },
  /**
   * @param {string} taskId
   * @param {string} peerId
   */
  claim(taskId, peerId) {
    return { op: "claim", payload: { taskId, assignee: peerId } };
  },
  /**
   * @param {string} taskId
   * @param {string} note
   */
  note(taskId, note) {
    return { op: "note", payload: { taskId, note } };
  },
  /**
   * @param {string} taskId
   * @param {string | null} assignee
   */
  complete(taskId, assignee) {
    return assignee
      ? { op: "complete", payload: { taskId, assignee } }
      : { op: "complete", payload: { taskId } };
  },
  /**
   * @param {string} taskId
   */
  remove(taskId) {
    return { op: "remove", payload: { taskId } };
  },
});

/**
 * Create a short, collision-resistant task id.
 * @param {string} prefix
 * @param {() => string} [randomFn]
 * @returns {string}
 */
export function makeTaskId(prefix = "task", randomFn) {
  const rand =
    typeof randomFn === "function"
      ? randomFn()
      : typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
      ? crypto.randomUUID().slice(0, 6)
      : Math.random().toString(36).slice(2, 8);
  return `${prefix}-${Date.now().toString(36)}-${rand}`;
}
