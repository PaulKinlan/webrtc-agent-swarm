import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  FLOW_ACTION_STEPS,
  FLOW_STEPS,
  FLOW_STEP_IDS,
  buildStepReadout,
  createFlowState,
  flowActionForOp,
  flowStepClasses,
  flowStepStatusLabel,
  getFlowStep,
  reduceFlowState,
} from "../public/lib/swarm-flow.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const html = fs.readFileSync(path.join(root, "public/index.html"), "utf8");

test("FLOW_STEPS describes the 5-step lifecycle in order and matches #swarm-flow markup", () => {
  assert.deepEqual(FLOW_STEP_IDS, ["handshake", "p2p", "enqueue", "claim", "merge"]);
  assert.deepEqual(
    FLOW_STEPS.map((s) => s.number),
    [1, 2, 3, 4, 5]
  );
  for (const step of FLOW_STEPS) {
    const btn = new RegExp(
      `<button[^>]*class="flow-step-btn"[^>]*data-step="${step.id}"[\\s\\S]*?<span class="flow-num"[^>]*>${step.number}</span>`
    );
    assert.match(html, btn, `Missing flow button for ${step.id}`);
    const titleHtml = step.title.replace(/&/g, "&amp;");
    assert.ok(html.includes(`<span class="flow-title">${titleHtml}</span>`), `HTML title mismatch for ${step.id}`);
    assert.ok(step.summary.length > 40, `Summary too short for ${step.id}`);
  }
  assert.match(html, /<section id="swarm-flow" class="flow-section host-only"/);
  assert.match(html, /id="flow-inspector"[^>]*aria-live="polite"/);
  assert.equal(getFlowStep("merge")?.title, "Offline Split & Merge");
  assert.equal(getFlowStep("nope"), null);
});

test("#swarm-flow sits at the top of #live-demo, above the guided demos and workbench", () => {
  const anchor = html.indexOf('id="live-demo"');
  const flow = html.indexOf('<section id="swarm-flow"');
  const demos = html.indexOf('id="btn-demo-connect"');
  const workbench = html.indexOf('class="workbench-grid"');
  const diagnostics = html.indexOf('class="diagnostics-section');
  assert.ok(anchor > 0 && anchor < flow, "flow must follow the #live-demo anchor");
  assert.ok(flow < demos && demos < workbench && workbench < diagnostics);
  assert.equal((html.slice(anchor, flow).match(/<section/g) || []).length, 0, "no section between anchor and flow");
});

test("reduceFlowState: connect start/pass lights steps 1-2 and settles them as pass", () => {
  const s0 = createFlowState();
  const s1 = reduceFlowState(s0, "connect", "start");
  assert.equal(s1.steps.handshake.active, true);
  assert.equal(s1.steps.p2p.active, true);
  assert.equal(s1.steps.enqueue.active, false);
  assert.equal(s1.focusStep, "handshake");
  assert.equal(s1.lastAction, "connect");
  assert.deepEqual(flowStepClasses(s1.steps.p2p), ["is-active"]);

  const s2 = reduceFlowState(s1, "connect", "pass");
  assert.deepEqual(flowStepClasses(s2.steps.handshake), ["is-pass"]);
  assert.deepEqual(flowStepClasses(s2.steps.p2p), ["is-pass"]);
  assert.equal(flowStepStatusLabel(s2.steps.p2p), "Verified");

  // prior states are not mutated
  assert.equal(s0.steps.handshake.active, false);
  assert.equal(s1.steps.handshake.status, "idle");
});

test("reduceFlowState: enqueue -> claim -> note -> complete moves the active marker to step 4 and passes it", () => {
  let s = reduceFlowState(createFlowState(), "connect", "pass");
  s = reduceFlowState(s, "enqueue", "start");
  assert.deepEqual(flowStepClasses(s.steps.enqueue), ["is-active"]);
  s = reduceFlowState(s, "enqueue", "pass");
  s = reduceFlowState(s, "claim", "start");
  assert.deepEqual(flowStepClasses(s.steps.enqueue), ["is-pass"], "enqueue keeps pass, loses active");
  assert.deepEqual(flowStepClasses(s.steps.claim), ["is-active"]);
  assert.equal(s.focusStep, "claim");
  s = reduceFlowState(s, "note", "start");
  assert.deepEqual(flowStepClasses(s.steps.claim), ["is-active"]);
  s = reduceFlowState(s, "complete", "pass");
  assert.deepEqual(flowStepClasses(s.steps.claim), ["is-pass"]);
  assert.deepEqual(flowStepClasses(s.steps.handshake), ["is-pass"], "earlier passes are kept");
});

test("reduceFlowState: offline conflict warns then passes step 5; disconnect warns step 2; guard-422 maps to step 1", () => {
  let s = reduceFlowState(createFlowState(), "offline-conflict", "start");
  assert.deepEqual(flowStepClasses(s.steps.merge), ["is-active"]);
  s = reduceFlowState(s, "offline-conflict", "warn");
  assert.deepEqual(flowStepClasses(s.steps.merge), ["is-warn"]);
  assert.equal(flowStepStatusLabel(s.steps.merge), "Diverged");
  s = reduceFlowState(s, "connect", "start");
  assert.deepEqual(flowStepClasses(s.steps.merge), ["is-warn"], "warn survives other actions starting");
  s = reduceFlowState(s, "offline-conflict", "pass");
  assert.deepEqual(flowStepClasses(s.steps.merge), ["is-pass"]);

  s = reduceFlowState(s, "disconnect", "warn");
  assert.deepEqual(flowStepClasses(s.steps.p2p), ["is-warn"]);
  s = reduceFlowState(s, "guard-422", "pass");
  assert.deepEqual(flowStepClasses(s.steps.handshake), ["is-pass"]);
  s = reduceFlowState(s, "guard-422", "reset");
  assert.deepEqual(flowStepClasses(s.steps.handshake), []);

  const partial = reduceFlowState(createFlowState(), "connect", "pass", ["p2p"]);
  assert.equal(partial.steps.handshake.status, "idle");
  assert.equal(partial.steps.p2p.status, "pass");
  assert.throws(() => reduceFlowState(createFlowState(), /** @type {any} */ ("bogus"), "start"), RangeError);
});

test("every flow action maps to known steps and CRDT ops map to flow actions", () => {
  for (const [action, steps] of Object.entries(FLOW_ACTION_STEPS)) {
    assert.ok(steps.length > 0, `${action} has no steps`);
    for (const id of steps) assert.ok(FLOW_STEP_IDS.includes(id), `${action} -> unknown ${id}`);
  }
  assert.equal(flowActionForOp("enqueue"), "enqueue");
  assert.equal(flowActionForOp("claim"), "claim");
  assert.equal(flowActionForOp("note"), "note");
  assert.equal(flowActionForOp("complete"), "complete");
  assert.equal(flowActionForOp("remove"), "delete");
  assert.equal(flowActionForOp("update"), null);
});

test("buildStepReadout returns plain-string rows for every step from a live snapshot", () => {
  const snapshot = {
    signalingState: "Stopped (P2P open)",
    doHttpCalls: 9,
    guardStatus: "HTTP 422 rejected task payload",
    sqliteTables: ["signals"],
    serverTaskRows: 0,
    channelState: "open",
    icePair: "host ↔ host (udp)",
    txFrames: 4,
    rxFrames: 5,
    opsCount: 4,
    clock: 4,
    queuedCount: 0,
    claimedCount: 0,
    doneCount: 1,
    idbRecords: "1 records",
    localDigest: "abc",
    remoteDigest: "abc",
    digestsMatch: true,
    vectorClock: '{"peer-a":1,"peer-b":4}',
    deltaSummary: "120 B saved",
    tombstones: 0,
    drillStatus: "Not run",
  };
  for (const id of FLOW_STEP_IDS) {
    const rows = buildStepReadout(id, snapshot);
    assert.ok(rows.length >= 4, `${id} readout too short`);
    for (const row of rows) {
      assert.equal(typeof row.label, "string");
      assert.equal(typeof row.value, "string");
    }
  }
  const p2p = buildStepReadout("p2p", snapshot);
  assert.equal(p2p.find((r) => r.label === "Frames")?.value, "4 tx / 5 rx");
  assert.match(p2p.find((r) => r.label === "Data path")?.value ?? "", /server off-path/);
  const handshake = buildStepReadout("handshake", snapshot);
  assert.equal(handshake.find((r) => r.label === "DO SQLite tables")?.value, "signals");
  assert.equal(buildStepReadout("claim", snapshot).at(-1)?.value, "Yes");
  assert.equal(buildStepReadout("merge", {}).find((r) => r.label === "Digests match")?.value, "Not yet");
});
