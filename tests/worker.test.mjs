import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import {
  MAX_SIGNAL_BODY_BYTES,
  SIGNAL_TTL_MS,
  SwarmSignalingStore,
  handleApiRequest,
} from "../src/signaling-core.ts";
import { summarizeIceStats } from "../public/lib/ice-stats.js";

/**
 * Real in-memory SQLite adapter matching Cloudflare Durable Object SqlStorage API.
 */
function createSqliteAdapter(nowFn = () => Date.now()) {
  const db = new DatabaseSync(":memory:");
  /** @type {number[]} */
  const scheduledAlarms = [];
  let deletedAlarms = 0;

  const sql = {
    exec(query, ...bindings) {
      const trimmed = query.trim();
      if (/^(SELECT|PRAGMA)\b/i.test(trimmed) || /\bRETURNING\b/i.test(trimmed)) {
        const stmt = db.prepare(trimmed);
        const rows = stmt.all(...bindings);
        return {
          one() {
            return rows[0];
          },
          toArray() {
            return rows;
          },
        };
      }
      if (bindings.length === 0) {
        db.exec(trimmed);
      } else {
        db.prepare(trimmed).run(...bindings);
      }
      return {
        one() {
          return undefined;
        },
        toArray() {
          return [];
        },
      };
    },
  };

  const store = new SwarmSignalingStore({
    sql,
    setAlarm: async (ts) => {
      scheduledAlarms.push(ts);
    },
    deleteAlarm: async () => {
      deletedAlarms += 1;
    },
    now: nowFn,
    log: () => {},
  });
  store.initSchema();

  return {
    db,
    store,
    scheduledAlarms,
    getDeletedAlarms: () => deletedAlarms,
  };
}

function createJsonResponder() {
  return (data, status = 200, extraHeaders = undefined) => {
    const headers = new Headers({
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    });
    if (extraHeaders) {
      for (const [k, v] of Object.entries(extraHeaders)) {
        headers.set(k, v);
      }
    }
    return Response.json(data, { status, headers });
  };
}

function createNamespaceFromStore(store) {
  return {
    idFromName(name) {
      return name;
    },
    get() {
      return store;
    },
  };
}

test("HEAD and GET /api/health succeed while unsupported methods return 405", async () => {
  const { store } = createSqliteAdapter();
  const ns = createNamespaceFromStore(store);
  const respond = createJsonResponder();

  const getRes = await handleApiRequest(
    new Request("https://example.test/api/health", { method: "GET" }),
    new URL("https://example.test/api/health"),
    ns,
    respond
  );
  assert.equal(getRes.status, 200);
  const body = await getRes.json();
  assert.equal(body.ok, true);
  assert.equal(body.service, "webrtc-agent-swarm");

  const headRes = await handleApiRequest(
    new Request("https://example.test/api/health", { method: "HEAD" }),
    new URL("https://example.test/api/health"),
    ns,
    respond
  );
  assert.equal(headRes.status, 200);
  assert.equal(await headRes.text(), "");
  assert.match(headRes.headers.get("Content-Type") || "", /application\/json/);

  const postRes = await handleApiRequest(
    new Request("https://example.test/api/health", { method: "POST" }),
    new URL("https://example.test/api/health"),
    ns,
    respond
  );
  assert.equal(postRes.status, 405);
  assert.equal(postRes.headers.get("Allow"), "GET, HEAD");
});

test("SwarmSignalingStore introspects real sqlite_master tables and COUNT(*) dynamically", async () => {
  let fakeNow = 1_700_000_000_000;
  const { db, store, scheduledAlarms, getDeletedAlarms } = createSqliteAdapter(() => fakeNow);
  const ns = createNamespaceFromStore(store);
  const respond = createJsonResponder();

  // Initial status shows only the "signals" table and 0 rows
  const initialStatusRes = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/status"),
    new URL("https://example.test/api/room/demo-room/status"),
    ns,
    respond
  );
  assert.equal(initialStatusRes.status, 200);
  const initialStatus = await initialStatusRes.json();
  assert.deepEqual(initialStatus.sqliteTables, ["signals"]);
  assert.deepEqual(initialStatus.nonSignalTables, []);
  assert.equal(initialStatus.serverTaskStorage, 0);
  assert.equal(initialStatus.activeSignalCount, 0);
  assert.equal(initialStatus.signalingOnly, true);

  // Post a valid SDP offer
  const offerRes = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/signal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        fromPeer: "peer-a",
        toPeer: "peer-b",
        type: "offer",
        sdp: { type: "offer", sdp: "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\n" },
      }),
    }),
    new URL("https://example.test/api/room/demo-room/signal"),
    ns,
    respond
  );
  assert.equal(offerRes.status, 201);
  const posted = await offerRes.json();
  assert.equal(posted.seq, 1);
  assert.equal(posted.activeSignalCount, 1);
  assert.equal(posted.serverTaskStorage, 0);
  assert.equal(scheduledAlarms.length, 1);

  // Peer B reads the offer
  const pollRes = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/signals?forPeer=peer-b&afterSeq=0"),
    new URL("https://example.test/api/room/demo-room/signals?forPeer=peer-b&afterSeq=0"),
    ns,
    respond
  );
  assert.equal(pollRes.status, 200);
  const polled = await pollRes.json();
  assert.equal(polled.signals.length, 1);
  assert.equal(polled.signals[0].kind, "offer");

  // Advance clock past TTL and run alarm() -> prunes expired rows
  fakeNow += SIGNAL_TTL_MS + 1;
  await store.alarm();
  const afterPrune = await store.getStatus("demo-room");
  assert.equal(afterPrune.activeSignalCount, 0);

  // Prove introspection is live SQLite (not hardcoded 0) by creating an extra table
  db.exec("CREATE TABLE rogue_tasks (id INTEGER PRIMARY KEY, title TEXT)");
  db.exec("INSERT INTO rogue_tasks (title) VALUES ('a'), ('b')");
  const mutatedStatus = await store.getStatus("demo-room");
  assert.deepEqual(mutatedStatus.sqliteTables, ["rogue_tasks", "signals"]);
  assert.deepEqual(mutatedStatus.nonSignalTables, ["rogue_tasks"]);
  assert.equal(mutatedStatus.serverTaskStorage, 2);
  assert.equal(mutatedStatus.signalingOnly, false);

  // Clear signals deletes alarm cleanly
  const clearRes = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/signals", { method: "DELETE" }),
    new URL("https://example.test/api/room/demo-room/signals"),
    ns,
    respond
  );
  assert.equal(clearRes.status, 200);
  assert.equal(getDeletedAlarms(), 1);
});

test("signaling endpoint enforces HTTP 422 on task keys and UTF-8 byte limit HTTP 413", async () => {
  const { store } = createSqliteAdapter();
  const ns = createNamespaceFromStore(store);
  const respond = createJsonResponder();

  const reject422 = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/signal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        fromPeer: "peer-a",
        toPeer: "peer-b",
        type: "offer",
        sdp: { type: "offer", sdp: "v=0\r\n" },
        tasks: [{ title: "blocked" }],
      }),
    }),
    new URL("https://example.test/api/room/demo-room/signal"),
    ns,
    respond
  );
  assert.equal(reject422.status, 422);

  // Multi-byte UTF-8 payload: 30,000 3-byte chars = 30,000 UTF-16 code units (< 72 KB)
  // but 90,000 UTF-8 bytes (> 72 KB MAX_SIGNAL_BODY_BYTES). Must return HTTP 413.
  const multiByteBody = JSON.stringify({
    fromPeer: "peer-a",
    type: "offer",
    sdp: { type: "offer", sdp: "€".repeat(30_000) },
  });
  assert.ok(multiByteBody.length < MAX_SIGNAL_BODY_BYTES);
  assert.ok(new TextEncoder().encode(multiByteBody).byteLength > MAX_SIGNAL_BODY_BYTES);

  const reject413 = await handleApiRequest(
    new Request("https://example.test/api/room/demo-room/signal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: multiByteBody,
    }),
    new URL("https://example.test/api/room/demo-room/signal"),
    ns,
    respond
  );
  assert.equal(reject413.status, 413);
});

test("summarizeIceStats classifies host, srflx, and relay candidate pairs from RTCStatsReport", () => {
  const hostReport = new Map([
    ["t1", { id: "t1", type: "transport", selectedCandidatePairId: "p1" }],
    ["lc1", { id: "lc1", type: "local-candidate", candidateType: "host", protocol: "udp" }],
    ["lc2", { id: "lc2", type: "local-candidate", candidateType: "srflx", protocol: "udp" }],
    ["rc1", { id: "rc1", type: "remote-candidate", candidateType: "host", protocol: "udp" }],
    [
      "p1",
      {
        id: "p1",
        type: "candidate-pair",
        state: "succeeded",
        nominated: true,
        localCandidateId: "lc1",
        remoteCandidateId: "rc1",
        currentRoundTripTime: 0.0014,
        bytesSent: 512,
        bytesReceived: 1024,
      },
    ],
  ]);

  const hostSummary = summarizeIceStats(hostReport);
  assert.equal(hostSummary.hasActivePair, true);
  assert.equal(hostSummary.localCandidateType, "host");
  assert.equal(hostSummary.remoteCandidateType, "host");
  assert.equal(hostSummary.protocol, "udp");
  assert.equal(hostSummary.rttMs, 1.4);
  assert.equal(hostSummary.usesRelay, false);
  assert.equal(hostSummary.directP2p, true);
  assert.deepEqual(hostSummary.gatheredLocalTypes, { host: 1, srflx: 1, prflx: 0, relay: 0 });
  assert.match(hostSummary.summary, /host <-> host · udp · 1\.4 ms \(direct\)/);

  const relaySummary = summarizeIceStats([
    { id: "lc-r", type: "local-candidate", candidateType: "relay", protocol: "tcp" },
    { id: "rc-s", type: "remote-candidate", candidateType: "srflx", protocol: "udp" },
    {
      id: "p-r",
      type: "candidate-pair",
      state: "succeeded",
      nominated: true,
      localCandidateId: "lc-r",
      remoteCandidateId: "rc-s",
      currentRoundTripTime: 0.042,
    },
  ]);
  assert.equal(relaySummary.usesRelay, true);
  assert.equal(relaySummary.directP2p, false);
  assert.match(relaySummary.summary, /relay <-> srflx · tcp · 42\.0 ms \(TURN relay\)/);
});
