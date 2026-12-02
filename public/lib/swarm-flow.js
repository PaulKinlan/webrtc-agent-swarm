/**
 * Pure model for the 5-step swarm lifecycle diagram (#swarm-flow).
 * Maps workbench actions to step highlights and builds plain-text inspector
 * readouts. No DOM access, so it runs unchanged in Node tests and browsers.
 */

/** @type {ReadonlyArray<import("./swarm-flow.d.ts").FlowStep>} */
export const FLOW_STEPS = Object.freeze([
  Object.freeze({
    id: "handshake",
    number: 1,
    title: "Brief Handshake",
    tech: "SwarmSignaling DO · 120s TTL",
    summary:
      "Peer A and Peer B swap SDP offer/answer and ICE candidates once through the Durable Object. Task writes get HTTP 422 and polling stops as soon as P2P opens.",
  }),
  Object.freeze({
    id: "p2p",
    number: 2,
    title: "Direct P2P Link",
    tech: "RTCDataChannel",
    summary:
      "An encrypted browser-to-browser channel opens. pc.getStats() reports the active host/srflx candidate pair. No central database sits on the data path.",
  }),
  Object.freeze({
    id: "enqueue",
    number: 3,
    title: "Enqueue Task",
    tech: "enqueue · IndexedDB",
    summary:
      "Either peer posts a task card. It is stored in local IndexedDB at clock + 1 and sent to the other peer as one small CRDT op over the channel.",
  }),
  Object.freeze({
    id: "claim",
    number: 4,
    title: "Claim & Complete",
    tech: "claim → note → complete",
    summary:
      "Another peer claims the card (Owned by Peer B, so two peers do not duplicate work), adds a finding note, and marks it Done. Both peers reach the same SHA-256 digest.",
  }),
  Object.freeze({
    id: "merge",
    number: 5,
    title: "Offline Split & Merge",
    tech: "LWW CRDT · vector clocks",
    summary:
      "Disconnect P2P, let Peer A delete while Peer B claims the same card offline, then reconnect. Vector-clock delta sync exchanges missing ops and merges by Lamport clock + peer ID tie-break.",
  }),
]);

/** @type {ReadonlyArray<import("./swarm-flow.d.ts").FlowStepId>} */
export const FLOW_STEP_IDS = Object.freeze(FLOW_STEPS.map((step) => step.id));

/**
 * Which steps each workbench action touches. The first entry is the primary
 * step shown in the inspector when that action fires.
 * @type {Readonly<Record<import("./swarm-flow.d.ts").FlowAction, ReadonlyArray<import("./swarm-flow.d.ts").FlowStepId>>>}
 */
export const FLOW_ACTION_STEPS = Object.freeze({
  connect: Object.freeze(["handshake", "p2p"]),
  disconnect: Object.freeze(["p2p"]),
  enqueue: Object.freeze(["enqueue"]),
  claim: Object.freeze(["claim"]),
  note: Object.freeze(["claim"]),
  complete: Object.freeze(["claim"]),
  delete: Object.freeze(["enqueue"]),
  "offline-conflict": Object.freeze(["merge"]),
  "delta-sync": Object.freeze(["merge"]),
  "guard-422": Object.freeze(["handshake"]),
});

/**
 * Map a CRDT op name to the flow action it represents.
 * @param {string} op
 * @returns {import("./swarm-flow.d.ts").FlowAction | null}
 */
export function flowActionForOp(op) {
  switch (op) {
    case "enqueue":
    case "add":
      return "enqueue";
    case "claim":
      return "claim";
    case "note":
      return "note";
    case "complete":
      return "complete";
    case "remove":
    case "delete":
      return "delete";
    default:
      return null;
  }
}

/**
 * @returns {import("./swarm-flow.d.ts").FlowState}
 */
export function createFlowState() {
  /** @type {Record<string, import("./swarm-flow.d.ts").FlowStepState>} */
  const steps = {};
  for (const id of FLOW_STEP_IDS) {
    steps[id] = { status: "idle", active: false };
  }
  return {
    steps: /** @type {import("./swarm-flow.d.ts").FlowState["steps"]} */ (steps),
    lastAction: null,
    focusStep: null,
  };
}

/**
 * Apply one action phase to the flow state (pure; returns a new state).
 * - "start": the action's steps become active; every other step stops being active.
 * - "pass" / "warn": the action's steps settle with that status and stop being active.
 * - "reset": the action's steps return to idle.
 * @param {import("./swarm-flow.d.ts").FlowState | null | undefined} prev
 * @param {import("./swarm-flow.d.ts").FlowAction} action
 * @param {import("./swarm-flow.d.ts").FlowPhase} phase
 * @param {ReadonlyArray<import("./swarm-flow.d.ts").FlowStepId>} [onlySteps] optional subset of the action's steps
 * @returns {import("./swarm-flow.d.ts").FlowState}
 */
export function reduceFlowState(prev, action, phase, onlySteps) {
  const base = prev && prev.steps ? prev : createFlowState();
  const mapped = FLOW_ACTION_STEPS[action];
  if (!mapped) {
    throw new RangeError(`Unknown flow action: ${String(action)}`);
  }
  const targets = onlySteps ? mapped.filter((id) => onlySteps.includes(id)) : mapped.slice();
  const targetSet = new Set(targets);

  /** @type {Record<string, import("./swarm-flow.d.ts").FlowStepState>} */
  const steps = {};
  for (const id of FLOW_STEP_IDS) {
    const current = base.steps[id] || { status: "idle", active: false };
    let next = { status: current.status, active: current.active };
    if (phase === "start") {
      next.active = targetSet.has(id);
    } else if (targetSet.has(id)) {
      if (phase === "pass") next = { status: "pass", active: false };
      else if (phase === "warn") next = { status: "warn", active: false };
      else if (phase === "reset") next = { status: "idle", active: false };
    }
    steps[id] = next;
  }

  return {
    steps: /** @type {import("./swarm-flow.d.ts").FlowState["steps"]} */ (steps),
    lastAction: action,
    focusStep: targets[0] ?? base.focusStep ?? null,
  };
}

/**
 * CSS classes for a step node: is-active, is-pass, is-warn.
 * @param {import("./swarm-flow.d.ts").FlowStepState | null | undefined} stepState
 * @returns {string[]}
 */
export function flowStepClasses(stepState) {
  /** @type {string[]} */
  const classes = [];
  if (!stepState) return classes;
  if (stepState.active) classes.push("is-active");
  if (stepState.status === "pass") classes.push("is-pass");
  if (stepState.status === "warn") classes.push("is-warn");
  return classes;
}

/**
 * Short status label for a step (used in the step badge and inspector).
 * @param {import("./swarm-flow.d.ts").FlowStepState | null | undefined} stepState
 * @returns {string}
 */
export function flowStepStatusLabel(stepState) {
  if (!stepState) return "Waiting";
  if (stepState.active) return "Running";
  if (stepState.status === "pass") return "Verified";
  if (stepState.status === "warn") return "Diverged";
  return "Waiting";
}

/**
 * @param {unknown} value
 * @param {string} fallback
 */
function text(value, fallback = "—") {
  if (value === null || value === undefined || value === "") return fallback;
  return String(value);
}

/**
 * Build the inspector readout rows for one step from a live telemetry snapshot.
 * Values are plain strings so the caller can render them with textContent.
 * @param {import("./swarm-flow.d.ts").FlowStepId} stepId
 * @param {Partial<import("./swarm-flow.d.ts").FlowSnapshot>} snapshot
 * @returns {import("./swarm-flow.d.ts").FlowReadoutRow[]}
 */
export function buildStepReadout(stepId, snapshot) {
  const s = snapshot || {};
  switch (stepId) {
    case "handshake":
      return [
        { label: "Signaling state", value: text(s.signalingState, "idle") },
        { label: "DO HTTP calls", value: text(s.doHttpCalls, "0") },
        { label: "422 guard", value: text(s.guardStatus, "Not probed") },
        {
          label: "DO SQLite tables",
          value: Array.isArray(s.sqliteTables) && s.sqliteTables.length > 0 ? s.sqliteTables.join(", ") : "Not checked",
        },
        { label: "Server task rows", value: text(s.serverTaskRows, "0") },
      ];
    case "p2p":
      return [
        { label: "RTCDataChannel", value: text(s.channelState, "closed") },
        { label: "Active ICE pair", value: text(s.icePair, "No active ICE pair") },
        { label: "Frames", value: `${text(s.txFrames, "0")} tx / ${text(s.rxFrames, "0")} rx` },
        { label: "Data path", value: s.channelState === "open" ? "Browser ↔ browser (server off-path)" : "Not connected" },
      ];
    case "enqueue":
      return [
        { label: "Local ops", value: text(s.opsCount, "0") },
        { label: "Lamport clock", value: text(s.clock, "0") },
        { label: "Queued cards", value: text(s.queuedCount, "0") },
        { label: "IndexedDB", value: text(s.idbRecords, "0 records") },
      ];
    case "claim":
      return [
        { label: "Claimed (in progress)", value: text(s.claimedCount, "0") },
        { label: "Done", value: text(s.doneCount, "0") },
        { label: "Local digest", value: text(s.localDigest) },
        { label: "Remote digest", value: text(s.remoteDigest) },
        { label: "Digests match", value: s.digestsMatch ? "Yes" : "Not yet" },
      ];
    case "merge":
      return [
        { label: "Vector clock", value: text(s.vectorClock, "{}") },
        { label: "Delta sync", value: text(s.deltaSummary, "0 B saved") },
        { label: "Tombstones", value: text(s.tombstones, "0") },
        { label: "Partition drill", value: text(s.drillStatus, "Not run") },
        { label: "Digests match", value: s.digestsMatch ? "Yes" : "Not yet" },
      ];
    default:
      return [];
  }
}

/**
 * Look up a step by id.
 * @param {string} stepId
 * @returns {import("./swarm-flow.d.ts").FlowStep | null}
 */
export function getFlowStep(stepId) {
  return FLOW_STEPS.find((step) => step.id === stepId) || null;
}
