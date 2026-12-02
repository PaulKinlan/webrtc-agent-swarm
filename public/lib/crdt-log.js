/**
 * Pure LWW-Element-Set / Ordered G-Log CRDT task-log merger.
 * Guarantees commutative, associative, and idempotent convergence across
 * out-of-order or duplicate WebRTC RTCDataChannel delivery.
 */

const ROOM_ID_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9_-]{2,47}$/;
const PEER_ID_PATTERN = /^[a-zA-Z0-9._-]{1,64}$/;

/**
 * Deterministic UTF-16 code-unit string comparator (locale-independent).
 * @param {string} a
 * @param {string} b
 * @returns {number}
 */
export function compareStrings(a, b) {
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

/**
 * Recursively canonicalize JSON-serializable values with sorted object keys
 * so local objects and JSON-roundtripped RTCDataChannel objects compare identically.
 * @param {unknown} value
 * @returns {unknown}
 */
export function canonicalizeValue(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : null;
  }
  if (Array.isArray(value)) {
    return value.map((item) => canonicalizeValue(item));
  }
  if (typeof value === "object") {
    /** @type {Record<string, unknown>} */
    const out = {};
    const keys = Object.keys(value).sort(compareStrings);
    for (const key of keys) {
      const prop = /** @type {Record<string, unknown>} */ (value)[key];
      if (prop !== undefined) {
        out[key] = canonicalizeValue(prop);
      }
    }
    return out;
  }
  return String(value);
}

/**
 * @param {string} peerId
 * @param {number} lamport
 * @param {string} id
 */
function compareStamps(a, b) {
  if (a.lamport !== b.lamport) {
    return a.lamport - b.lamport;
  }
  const peerDiff = compareStrings(a.peerId, b.peerId);
  if (peerDiff !== 0) return peerDiff;
  return compareStrings(a.id, b.id);
}

/**
 * @param {import("./crdt-log.d.ts").CrdtOperation} a
 * @param {import("./crdt-log.d.ts").CrdtOperation} b
 * @returns {number}
 */
export function compareOperations(a, b) {
  return compareStamps(a, b);
}

/**
 * Normalize and validate an incoming operation record.
 * @param {Partial<import("./crdt-log.d.ts").CrdtOperationInput>} input
 * @param {number} fallbackLamport
 * @param {number} fallbackSeq
 * @returns {import("./crdt-log.d.ts").CrdtOperation}
 */
function normalizeOperation(input, fallbackLamport, fallbackSeq) {
  if (!input || typeof input !== "object") {
    throw new TypeError("CRDT operation must be a non-null object");
  }
  const peerId = typeof input.peerId === "string" ? input.peerId.trim() : "";
  if (!PEER_ID_PATTERN.test(peerId)) {
    throw new RangeError("CRDT operation peerId must match /^[a-zA-Z0-9._-]{1,64}$/");
  }
  const op = typeof input.op === "string" ? input.op.trim() : "";
  if (!op) {
    throw new RangeError("CRDT operation op must be a non-empty string");
  }
  const lamport =
    typeof input.lamport === "number" && Number.isFinite(input.lamport) && input.lamport >= 0
      ? Math.floor(input.lamport)
      : fallbackLamport;

  const rawId = typeof input.id === "string" ? input.id.trim() : "";
  const id = rawId || `${lamport}:${peerId}:${fallbackSeq}`;
  const rawPayload =
    input.payload && typeof input.payload === "object" && !Array.isArray(input.payload)
      ? input.payload
      : { value: input.payload ?? null };
  const payload = /** @type {Record<string, unknown>} */ (canonicalizeValue(rawPayload));

  return {
    id,
    peerId,
    lamport,
    op,
    payload,
  };
}

/**
 * Derive deterministic LWW-Element-Set task projections from canonically sorted ops.
 * @param {import("./crdt-log.d.ts").CrdtOperation[]} sortedOps
 * @returns {Record<string, import("./crdt-log.d.ts").CrdtTaskView>}
 */
function materializeTasks(sortedOps) {
  /** @type {Map<string, any>} */
  const scratch = new Map();

  for (const entry of sortedOps) {
    const payload = entry.payload || {};
    const taskId =
      typeof payload.taskId === "string" && payload.taskId.trim()
        ? payload.taskId.trim()
        : entry.id;

    let task = scratch.get(taskId);
    if (!task) {
      task = {
        taskId,
        title: typeof payload.title === "string" ? payload.title : taskId,
        role: typeof payload.role === "string" ? payload.role : "worker",
        status: "queued",
        assignee: null,
        notes: [],
        removed: false,
        lamport: entry.lamport,
        updatedBy: entry.peerId,
        lastOpId: entry.id,
        addStamp: null,
        removeStamp: null,
      };
      scratch.set(taskId, task);
    }

    const stamp = { lamport: entry.lamport, peerId: entry.peerId, id: entry.id };

    if (entry.op === "remove" || entry.op === "delete") {
      if (!task.removeStamp || compareStamps(stamp, task.removeStamp) >= 0) {
        task.removeStamp = stamp;
      }
      task.status = "removed";
    } else {
      if (!task.addStamp || compareStamps(stamp, task.addStamp) >= 0) {
        task.addStamp = stamp;
      }
      if (typeof payload.title === "string" && payload.title.trim()) {
        task.title = payload.title.trim();
      }
      if (typeof payload.role === "string" && payload.role.trim()) {
        task.role = payload.role.trim();
      }
      if (entry.op === "enqueue" || entry.op === "add") {
        task.status = typeof payload.status === "string" ? payload.status : "queued";
        if (typeof payload.assignee === "string") {
          task.assignee = payload.assignee;
        }
      } else if (entry.op === "claim") {
        task.status = "claimed";
        task.assignee =
          typeof payload.assignee === "string" && payload.assignee.trim()
            ? payload.assignee.trim()
            : entry.peerId;
      } else if (entry.op === "complete") {
        task.status = "completed";
        if (typeof payload.assignee === "string" && payload.assignee.trim()) {
          task.assignee = payload.assignee.trim();
        } else if (!task.assignee) {
          task.assignee = entry.peerId;
        }
      } else if (entry.op === "update") {
        if (typeof payload.status === "string" && payload.status.trim()) {
          task.status = payload.status.trim();
        }
        if (typeof payload.assignee === "string") {
          task.assignee = payload.assignee;
        }
      }
      if (typeof payload.note === "string" && payload.note.trim()) {
        task.notes.push({
          id: entry.id,
          peerId: entry.peerId,
          lamport: entry.lamport,
          text: payload.note.trim(),
        });
      }
    }

    task.removed = Boolean(
      task.removeStamp && (!task.addStamp || compareStamps(task.removeStamp, task.addStamp) > 0)
    );
    if (task.removed) {
      task.status = "removed";
    } else if (task.status === "removed") {
      task.status = "queued";
    }
    task.lamport = entry.lamport;
    task.updatedBy = entry.peerId;
    task.lastOpId = entry.id;
  }

  /** @type {Record<string, import("./crdt-log.d.ts").CrdtTaskView>} */
  const orderedTasks = {};
  const sortedTaskIds = Array.from(scratch.keys()).sort(compareStrings);
  for (const taskId of sortedTaskIds) {
    orderedTasks[taskId] = scratch.get(taskId);
  }
  return orderedTasks;
}

/**
 * Create an empty CRDT task-log state.
 * @returns {import("./crdt-log.d.ts").CrdtState}
 */
export function createCrdtState() {
  return {
    version: 1,
    clock: 0,
    ops: [],
    tasks: {},
  };
}

/**
 * Rebuild a canonical CRDT state from an array of operations and base clock.
 * @param {import("./crdt-log.d.ts").CrdtOperation[]} opsList
 * @param {number} baseClock
 * @returns {import("./crdt-log.d.ts").CrdtState}
 */
function buildStateFromOps(opsList, baseClock) {
  /** @type {Map<string, import("./crdt-log.d.ts").CrdtOperation>} */
  const byId = new Map();
  let maxClock = Number.isFinite(baseClock) && baseClock >= 0 ? Math.floor(baseClock) : 0;

  for (let i = 0; i < opsList.length; i += 1) {
    const normalized = normalizeOperation(opsList[i], 1, i + 1);
    if (normalized.lamport > maxClock) {
      maxClock = normalized.lamport;
    }
    const existing = byId.get(normalized.id);
    if (!existing) {
      byId.set(normalized.id, normalized);
    } else {
      const cmp = compareOperations(existing, normalized);
      if (cmp < 0) {
        byId.set(normalized.id, normalized);
      } else if (cmp === 0) {
        // Same (lamport, peerId, id): pick canonical JSON lexicographical winner
        const existingJson = JSON.stringify(existing);
        const incomingJson = JSON.stringify(normalized);
        if (compareStrings(existingJson, incomingJson) < 0) {
          byId.set(normalized.id, normalized);
        }
      }
    }
  }

  const sortedOps = Array.from(byId.values()).sort(compareOperations);
  return {
    version: 1,
    clock: maxClock,
    ops: sortedOps,
    tasks: materializeTasks(sortedOps),
  };
}

/**
 * Append a new operation to the CRDT task log purely (does not mutate input state).
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} state
 * @param {import("./crdt-log.d.ts").CrdtOperationInput} opInput
 * @returns {import("./crdt-log.d.ts").CrdtState}
 */
export function appendOperation(state, opInput) {
  const base = state && Array.isArray(state.ops) ? state : createCrdtState();
  const nextLamport = (typeof base.clock === "number" && Number.isFinite(base.clock) ? base.clock : 0) + 1;
  const nextOp = normalizeOperation(opInput, nextLamport, base.ops.length + 1);
  return buildStateFromOps([...base.ops, nextOp], Math.max(base.clock || 0, nextOp.lamport));
}

/**
 * Merge two CRDT task-log states with mathematical commutativity, associativity,
 * and idempotence.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} stateA
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} stateB
 * @returns {import("./crdt-log.d.ts").CrdtState}
 */
export function mergeCrdtStates(stateA, stateB) {
  const opsA = stateA && Array.isArray(stateA.ops) ? stateA.ops : [];
  const opsB = stateB && Array.isArray(stateB.ops) ? stateB.ops : [];
  const clockA = stateA && typeof stateA.clock === "number" ? stateA.clock : 0;
  const clockB = stateB && typeof stateB.clock === "number" ? stateB.clock : 0;
  return buildStateFromOps([...opsA, ...opsB], Math.max(clockA, clockB));
}

/**
 * Return non-removed tasks in deterministic order.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} state
 * @returns {import("./crdt-log.d.ts").CrdtTaskView[]}
 */
export function listActiveTasks(state) {
  if (!state || !state.tasks) return [];
  return Object.values(state.tasks)
    .filter((task) => !task.removed)
    .sort((a, b) => {
      if (a.lamport !== b.lamport) return b.lamport - a.lamport;
      return compareStrings(a.taskId, b.taskId);
    });
}

// Pure-JS FIPS 180-4 SHA-256 constants and implementation so computeLogDigest()
// is synchronous, zero-dependency, and byte-identical in Node 25 and Browsers.
const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

/**
 * @param {string} input
 * @returns {string}
 */
function sha256Hex(input) {
  const bytes = new TextEncoder().encode(input);
  const bitLen = bytes.length * 8;
  const paddedLen = Math.ceil((bytes.length + 9) / 64) * 64;
  const padded = new Uint8Array(paddedLen);
  padded.set(bytes);
  padded[bytes.length] = 0x80;

  const view = new DataView(padded.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  const h = new Uint32Array([
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
  ]);
  const w = new Uint32Array(64);

  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i += 1) {
      w[i] = view.getUint32(offset + i * 4, false);
    }
    for (let i = 16; i < 64; i += 1) {
      const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3);
      const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }

    let a = h[0];
    let b = h[1];
    let c = h[2];
    let d = h[3];
    let e = h[4];
    let f = h[5];
    let g = h[6];
    let hh = h[7];

    for (let i = 0; i < 64; i += 1) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const temp1 = (hh + S1 + ch + SHA256_K[i] + w[i]) >>> 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;

      hh = g;
      g = f;
      f = e;
      e = (d + temp1) >>> 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) >>> 0;
    }

    h[0] = (h[0] + a) >>> 0;
    h[1] = (h[1] + b) >>> 0;
    h[2] = (h[2] + c) >>> 0;
    h[3] = (h[3] + d) >>> 0;
    h[4] = (h[4] + e) >>> 0;
    h[5] = (h[5] + f) >>> 0;
    h[6] = (h[6] + g) >>> 0;
    h[7] = (h[7] + hh) >>> 0;
  }

  let hex = "";
  for (let i = 0; i < 8; i += 1) {
    hex += h[i].toString(16).padStart(8, "0");
  }
  return hex;
}

/**
 * Compute a deterministic SHA-256 digest of the canonical CRDT log state.
 * Peers that hold the same operation set produce identical digests.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} state
 * @returns {string}
 */
export function computeLogDigest(state) {
  const canonical = buildStateFromOps(
    state && Array.isArray(state.ops) ? state.ops : [],
    state && typeof state.clock === "number" ? state.clock : 0
  );
  const serialized = JSON.stringify({
    version: canonical.version,
    clock: canonical.clock,
    ops: canonical.ops,
  });
  return sha256Hex(serialized);
}

/**
 * Compute a per-peer vector clock summarizing the highest observed Lamport timestamp
 * authored by each peer in the canonical CRDT log.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} state
 * @returns {Record<string, number>}
 */
export function computeVectorClock(state) {
  /** @type {Record<string, number>} */
  const raw = {};
  const ops = state && Array.isArray(state.ops) ? state.ops : [];
  for (const op of ops) {
    if (!op || typeof op.peerId !== "string" || typeof op.lamport !== "number") continue;
    const prev = raw[op.peerId] ?? 0;
    if (op.lamport > prev) {
      raw[op.peerId] = op.lamport;
    }
  }
  /** @type {Record<string, number>} */
  const sorted = {};
  for (const peerId of Object.keys(raw).sort(compareStrings)) {
    sorted[peerId] = raw[peerId];
  }
  return sorted;
}

/**
 * Compute the minimal delta of operations that a remote peer is missing based on
 * its advertised vector clock, plus serialized UTF-8 byte savings vs full-state sync.
 * @param {import("./crdt-log.d.ts").CrdtState | null | undefined} localState
 * @param {Record<string, number> | null | undefined} remoteVectorClock
 * @returns {import("./crdt-log.d.ts").CrdtDeltaResult}
 */
export function computeDeltaOps(localState, remoteVectorClock) {
  const ops = localState && Array.isArray(localState.ops) ? localState.ops : [];
  const clockMap =
    remoteVectorClock && typeof remoteVectorClock === "object" ? remoteVectorClock : {};

  /** @type {import("./crdt-log.d.ts").CrdtOperation[]} */
  const missingOps = [];
  for (const op of ops) {
    const knownLamport =
      typeof clockMap[op.peerId] === "number" && Number.isFinite(clockMap[op.peerId])
        ? clockMap[op.peerId]
        : 0;
    if (op.lamport > knownLamport) {
      missingOps.push(op);
    }
  }

  const encoder = new TextEncoder();
  const fullBytes = encoder.encode(
    JSON.stringify({
      version: 1,
      clock: localState?.clock ?? 0,
      ops,
      tasks: localState?.tasks ?? {},
    })
  ).byteLength;
  const deltaBytes = encoder.encode(
    JSON.stringify({
      clock: localState?.clock ?? 0,
      ops: missingOps,
    })
  ).byteLength;

  return {
    ops: missingOps,
    fullOpsCount: ops.length,
    deltaOpsCount: missingOps.length,
    fullBytes,
    deltaBytes,
    savedBytes: Math.max(0, fullBytes - deltaBytes),
  };
}

/**
 * Validate a WebRTC signaling room slug.
 * @param {unknown} rawRoomId
 * @returns {{ ok: true, roomId: string } | { ok: false, error: string }}
 */
export function validateRoomId(rawRoomId) {
  if (typeof rawRoomId !== "string") {
    return { ok: false, error: "roomId must be a string" };
  }
  const trimmed = rawRoomId.trim();
  if (!ROOM_ID_PATTERN.test(trimmed)) {
    return {
      ok: false,
      error: "roomId must be 3-48 characters using [a-zA-Z0-9_-] and start with an alphanumeric character",
    };
  }
  return { ok: true, roomId: trimmed };
}
