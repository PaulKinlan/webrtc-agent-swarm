import test from "node:test";
import assert from "node:assert/strict";
import {
  appendOperation,
  computeLogDigest,
  createCrdtState,
  mergeCrdtStates,
} from "../public/lib/crdt-log.js";
import {
  OUTAGE_SCENARIO,
  RELAY_LANES,
  RELAY_ROLES,
  cardActions,
  cleanText,
  groupTasksByLane,
  laneCounts,
  laneForTask,
  makeTaskId,
  normalizeRole,
  ownerLabel,
  peerLabel,
  relayOps,
} from "../public/lib/relay-desk.js";

let seq = 0;
/**
 * @param {import("../public/lib/crdt-log.d.ts").CrdtState} state
 * @param {string} peerId
 * @param {{ op: string, payload: Record<string, unknown> }} input
 * @param {number} [lamport]
 */
function apply(state, peerId, input, lamport) {
  seq += 1;
  return appendOperation(state, {
    id: `${peerId}-op-${seq}`,
    peerId,
    lamport: lamport ?? state.clock + 1,
    op: input.op,
    payload: input.payload,
  });
}

/** @param {import("../public/lib/crdt-log.d.ts").CrdtState} state */
function laneIds(state) {
  const board = groupTasksByLane(state);
  return {
    queued: board.queued.map((t) => t.taskId),
    claimed: board.claimed.map((t) => t.taskId),
    done: board.done.map((t) => t.taskId),
    tombstones: board.tombstones,
  };
}

test("RelayDesk defines 3 lanes, 4 roles, and the outage war-room preset", () => {
  assert.deepEqual(
    RELAY_LANES.map((l) => l.title),
    ["Queued", "Claimed (In Progress)", "Done"]
  );
  assert.deepEqual([...RELAY_ROLES], ["triage", "researcher", "executor", "verifier"]);
  const titles = OUTAGE_SCENARIO.map((c) => c.title);
  assert.ok(titles.includes("Investigate EU edge 502 spike on /checkout"));
  assert.ok(titles.includes("Verify TLS cert expiry on api.example"));
  assert.ok(titles.includes("Draft status page update"));
  assert.ok(titles.includes("Capture mobile Safari HAR trace"));
  for (const card of OUTAGE_SCENARIO) assert.ok(RELAY_ROLES.includes(card.role));
  assert.equal(peerLabel("peer-a"), "Dispatch Desk (Peer A)");
  assert.equal(peerLabel("peer-b"), "Field Agent (Peer B)");
});

test("3-lane transitions: enqueue -> claim -> note -> complete -> delete", () => {
  let s = createCrdtState();
  s = apply(s, "peer-a", relayOps.enqueue("t1", "Investigate EU edge 502 spike on /checkout", "triage"));
  assert.deepEqual(laneIds(s), { queued: ["t1"], claimed: [], done: [], tombstones: 0 });
  assert.equal(ownerLabel(s.tasks.t1), "Unclaimed");

  s = apply(s, "peer-b", relayOps.claim("t1", "peer-b"));
  assert.deepEqual(laneIds(s).claimed, ["t1"]);
  assert.equal(ownerLabel(s.tasks.t1), "Owned by Field Agent (Peer B)");

  s = apply(s, "peer-b", relayOps.note("t1", "502s isolated to fra-03"));
  assert.deepEqual(laneIds(s).claimed, ["t1"], "a note does not move the card");
  assert.equal(s.tasks.t1.notes.length, 1);
  assert.equal(s.tasks.t1.notes[0].text, "502s isolated to fra-03");
  assert.equal(s.tasks.t1.notes[0].peerId, "peer-b");

  s = apply(s, "peer-b", relayOps.complete("t1", "peer-b"));
  assert.deepEqual(laneIds(s), { queued: [], claimed: [], done: ["t1"], tombstones: 0 });
  assert.equal(ownerLabel(s.tasks.t1), "Completed by Field Agent (Peer B)");
  assert.equal(s.tasks.t1.notes.length, 1, "notes survive completion");

  s = apply(s, "peer-a", relayOps.remove("t1"));
  assert.deepEqual(laneIds(s), { queued: [], claimed: [], done: [], tombstones: 1 });
  assert.equal(laneForTask(s.tasks.t1), null);
  assert.deepEqual(laneCounts(groupTasksByLane(s)), { queued: 0, claimed: 0, done: 0, tombstones: 1 });
});

test("two peers replaying each other's ops end on identical lanes and SHA-256 digests", () => {
  let a = createCrdtState();
  let b = createCrdtState();
  for (const [i, card] of OUTAGE_SCENARIO.entries()) {
    a = apply(a, "peer-a", relayOps.enqueue(`outage-${i}`, card.title, card.role));
  }
  b = mergeCrdtStates(b, a); // enqueue ops arrive over RTCDataChannel
  b = apply(b, "peer-b", relayOps.claim("outage-0", "peer-b"));
  b = apply(b, "peer-b", relayOps.note("outage-0", "Edge fra-03 returning 502"));
  b = apply(b, "peer-b", relayOps.complete("outage-0", "peer-b"));
  a = apply(a, "peer-a", relayOps.claim("outage-2", "peer-a"));

  const mergedA = mergeCrdtStates(a, b);
  const mergedB = mergeCrdtStates(b, a);
  assert.equal(computeLogDigest(mergedA), computeLogDigest(mergedB));
  assert.deepEqual(laneIds(mergedA), laneIds(mergedB));
  assert.deepEqual(laneIds(mergedA).done, ["outage-0"]);
  assert.deepEqual(laneIds(mergedA).claimed, ["outage-2"]);
  assert.deepEqual(laneIds(mergedA).queued.sort(), ["outage-1", "outage-3"]);
});

test("offline split: Peer A deletes while Peer B claims at the same Lamport clock; claim wins on both peers", () => {
  let base = createCrdtState();
  base = apply(base, "peer-a", relayOps.enqueue("lww-1", "Rotate leaked staging API key", "executor"));
  const conflictLamport = base.clock + 1;
  const offlineA = apply(base, "peer-a", relayOps.remove("lww-1"), conflictLamport);
  const offlineB = apply(base, "peer-b", relayOps.claim("lww-1", "peer-b"), conflictLamport);
  assert.equal(laneForTask(offlineA.tasks["lww-1"]), null);
  assert.equal(laneForTask(offlineB.tasks["lww-1"]), "claimed");

  const healedA = mergeCrdtStates(offlineA, offlineB);
  const healedB = mergeCrdtStates(offlineB, offlineA);
  assert.equal(computeLogDigest(healedA), computeLogDigest(healedB));
  assert.equal(laneForTask(healedA.tasks["lww-1"]), "claimed", "peer-b > peer-a tie-break keeps the claim");
  assert.equal(healedA.tasks["lww-1"].assignee, "peer-b");
});

test("cardActions enables the right buttons per lane and owner", () => {
  assert.deepEqual(cardActions({ status: "queued", assignee: null, removed: false }, "peer-a"), {
    claim: true,
    note: true,
    complete: true,
    remove: true,
  });
  assert.equal(cardActions({ status: "claimed", assignee: "peer-a", removed: false }, "peer-a").claim, false);
  assert.equal(cardActions({ status: "claimed", assignee: "peer-b", removed: false }, "peer-a").claim, true);
  assert.deepEqual(cardActions({ status: "completed", assignee: "peer-b", removed: false }, "peer-a"), {
    claim: false,
    note: true,
    complete: false,
    remove: true,
  });
  assert.deepEqual(cardActions({ status: "removed", assignee: null, removed: true }, "peer-a"), {
    claim: false,
    note: false,
    complete: false,
    remove: false,
  });
});

test("form helpers normalize roles, trim text, and build task ids", () => {
  assert.equal(normalizeRole("Verifier"), "verifier");
  assert.equal(normalizeRole("planner"), "triage");
  assert.equal(normalizeRole(42), "triage");
  assert.equal(cleanText("  Draft   status page \n update "), "Draft status page update");
  assert.equal(cleanText("   "), null);
  assert.equal(cleanText(null), null);
  assert.equal(cleanText("x".repeat(200))?.length, 120);
  assert.match(makeTaskId("outage", () => "abc123"), /^outage-[0-9a-z]+-abc123$/);
  assert.deepEqual(relayOps.complete("t", null), { op: "complete", payload: { taskId: "t" } });
});
