import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  appendOperation,
  computeLogDigest,
  createCrdtState,
  listActiveTasks,
  mergeCrdtStates,
  validateRoomId,
} from "../public/lib/crdt-log.js";
import { validatePeerId, validateSignalEnvelope } from "../public/lib/signaling-guard.js";

test("CRDT merge is commutative: merge(A, B) deep-equals merge(B, A)", () => {
  let stateA = createCrdtState();
  stateA = appendOperation(stateA, {
    id: "op-a-1",
    peerId: "peer-a",
    lamport: 1,
    op: "enqueue",
    payload: { taskId: "task-1", title: "Inspect CSP headers", role: "verifier" },
  });
  stateA = appendOperation(stateA, {
    id: "op-a-2",
    peerId: "peer-a",
    lamport: 3,
    op: "claim",
    payload: { taskId: "task-1", assignee: "peer-a" },
  });

  let stateB = createCrdtState();
  stateB = appendOperation(stateB, {
    id: "op-b-1",
    peerId: "peer-b",
    lamport: 2,
    op: "enqueue",
    payload: { taskId: "task-2", title: "Verify Web Locks", role: "executor" },
  });
  stateB = appendOperation(stateB, {
    id: "op-b-2",
    peerId: "peer-b",
    lamport: 4,
    op: "complete",
    payload: { taskId: "task-2", assignee: "peer-b" },
  });

  const mergedAB = mergeCrdtStates(stateA, stateB);
  const mergedBA = mergeCrdtStates(stateB, stateA);

  assert.deepStrictEqual(mergedAB, mergedBA);
  assert.equal(computeLogDigest(mergedAB), computeLogDigest(mergedBA));
  assert.equal(mergedAB.ops.length, 4);
  assert.equal(mergedAB.clock, 4);
});

test("CRDT merge is associative and idempotent across duplicate packets", () => {
  const op1 = {
    id: "op-1",
    peerId: "peer-a",
    lamport: 1,
    op: "enqueue",
    payload: { taskId: "t1", title: "Build CRDT", role: "planner" },
  };
  const op2 = {
    id: "op-2",
    peerId: "peer-b",
    lamport: 2,
    op: "claim",
    payload: { taskId: "t1", assignee: "peer-b" },
  };
  const op3 = {
    id: "op-3",
    peerId: "peer-c",
    lamport: 3,
    op: "complete",
    payload: { taskId: "t1", assignee: "peer-c" },
  };

  const a = appendOperation(createCrdtState(), op1);
  const b = appendOperation(createCrdtState(), op2);
  const c = appendOperation(createCrdtState(), op3);

  const leftAssoc = mergeCrdtStates(mergeCrdtStates(a, b), c);
  const rightAssoc = mergeCrdtStates(a, mergeCrdtStates(b, c));
  assert.deepStrictEqual(leftAssoc, rightAssoc);
  assert.equal(computeLogDigest(leftAssoc), computeLogDigest(rightAssoc));

  // Idempotence: merge(merge(A, B), B) === merge(A, B)
  const mergedAB = mergeCrdtStates(a, b);
  const mergedABB = mergeCrdtStates(mergedAB, b);
  assert.deepStrictEqual(mergedABB, mergedAB);
  assert.equal(computeLogDigest(mergedABB), computeLogDigest(mergedAB));

  // Re-appending / delivering duplicate operation out of order yields identical state
  const duplicateDelivered = mergeCrdtStates(leftAssoc, a);
  assert.deepStrictEqual(duplicateDelivered, leftAssoc);
});

test("Lamport clock tie-breaking and LWW-Element-Set tombstone resolution are deterministic", () => {
  // Both peers emit conflicting operations on task-x at exact same Lamport clock = 5
  const stateA = appendOperation(
    appendOperation(createCrdtState(), {
      id: "init-1",
      peerId: "peer-a",
      lamport: 1,
      op: "enqueue",
      payload: { taskId: "task-x", title: "Shared task", role: "executor" },
    }),
    {
      id: "tie-remove",
      peerId: "peer-a",
      lamport: 5,
      op: "remove",
      payload: { taskId: "task-x" },
    }
  );

  // peer-b > peer-a lexicographically, so peer-b's claim at lamport=5 outranks peer-a's remove at lamport=5
  const stateB = appendOperation(createCrdtState(), {
    id: "tie-claim",
    peerId: "peer-b",
    lamport: 5,
    op: "claim",
    payload: { taskId: "task-x", assignee: "peer-b" },
  });

  const ab = mergeCrdtStates(stateA, stateB);
  const ba = mergeCrdtStates(stateB, stateA);
  assert.deepStrictEqual(ab, ba);
  assert.equal(ab.tasks["task-x"].removed, false);
  assert.equal(ab.tasks["task-x"].status, "claimed");
  assert.equal(ab.tasks["task-x"].assignee, "peer-b");

  // Higher Lamport tombstone wins permanently over older add/claim
  const withLaterDelete = appendOperation(ab, {
    id: "op-delete-6",
    peerId: "peer-a",
    lamport: 6,
    op: "remove",
    payload: { taskId: "task-x" },
  });
  // Merging out-of-order older claim does NOT resurrect deleted task
  const outOfOrderMerge = mergeCrdtStates(withLaterDelete, stateB);
  assert.equal(outOfOrderMerge.tasks["task-x"].removed, true);
  assert.equal(listActiveTasks(outOfOrderMerge).length, 0);
});

test("computeLogDigest produces exact FIPS 180-4 SHA-256 hex matching Node crypto", () => {
  let state = createCrdtState();
  state = appendOperation(state, {
    id: "op-1",
    peerId: "peer-a",
    lamport: 1,
    op: "enqueue",
    payload: { z: 1, a: "hello", taskId: "t-digest" },
  });

  const digest = computeLogDigest(state);
  assert.match(digest, /^[0-9a-f]{64}$/);

  const expected = createHash("sha256")
    .update(
      JSON.stringify({
        version: state.version,
        clock: state.clock,
        ops: state.ops,
      })
    )
    .digest("hex");

  assert.equal(digest, expected);
});

test("validateRoomId enforces safe room slugs and rejects traversal or invalid characters", () => {
  assert.deepEqual(validateRoomId("demo-room"), { ok: true, roomId: "demo-room" });
  assert.deepEqual(validateRoomId("  Swarm_01  "), { ok: true, roomId: "Swarm_01" });

  assert.equal(validateRoomId("ab").ok, false);
  assert.equal(validateRoomId("-leading-dash").ok, false);
  assert.equal(validateRoomId("../etc/passwd").ok, false);
  assert.equal(validateRoomId("room with spaces").ok, false);
  assert.equal(validateRoomId("a".repeat(49)).ok, false);
  assert.equal(validateRoomId(12345).ok, false);
});

test("validateSignalEnvelope permits valid SDP/ICE signals and blocks task/CRDT payloads", () => {
  assert.equal(validatePeerId("peer-a").ok, true);
  assert.equal(validatePeerId("peer/bad").ok, false);

  const validOffer = validateSignalEnvelope({
    fromPeer: "peer-a",
    toPeer: "peer-b",
    type: "offer",
    sdp: { type: "offer", sdp: "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\n" },
  });
  assert.equal(validOffer.ok, true);

  const validCandidate = validateSignalEnvelope({
    fromPeer: "peer-b",
    type: "candidate",
    candidate: {
      candidate: "candidate:1 1 udp 2122260223 127.0.0.1 54321 typ host",
      sdpMid: "0",
      sdpMLineIndex: 0,
    },
  });
  assert.equal(validCandidate.ok, true);

  // Reject any attempt to store task/CRDT payloads on the signaling Durable Object
  const forbiddenTasks = validateSignalEnvelope({
    fromPeer: "peer-a",
    type: "offer",
    sdp: { type: "offer", sdp: "v=0\r\n" },
    tasks: [{ title: "Sneak payload onto server" }],
  });
  assert.equal(forbiddenTasks.ok, false);
  if (!forbiddenTasks.ok) {
    assert.equal(forbiddenTasks.status, 422);
  }

  const forbiddenOps = validateSignalEnvelope({
    fromPeer: "peer-a",
    type: "candidate",
    ops: [{ id: "1" }],
  });
  assert.equal(forbiddenOps.ok, false);
  if (!forbiddenOps.ok) {
    assert.equal(forbiddenOps.status, 422);
  }
});
