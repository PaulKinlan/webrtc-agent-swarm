/**
 * Ephemeral signaling payload validator.
 * Enforces the architectural boundary: the Cloudflare Durable Object relays ONLY
 * WebRTC SDP offers/answers, ICE candidates, and disconnect notices. Any task
 * or CRDT payload sent to the signaling plane is rejected.
 */

const PEER_ID_PATTERN = /^[a-zA-Z0-9._-]{1,32}$/;
const ALLOWED_TYPES = new Set(["offer", "answer", "candidate", "bye"]);
const ALLOWED_TOP_KEYS = new Set(["fromPeer", "toPeer", "type", "sdp", "candidate", "reason"]);
const FORBIDDEN_DATA_KEYS = new Set([
  "tasks",
  "task",
  "taskId",
  "ops",
  "op",
  "crdt",
  "payload",
  "digest",
  "entries",
]);

/**
 * @param {unknown} rawPeerId
 * @returns {{ ok: true, peerId: string } | { ok: false, error: string }}
 */
export function validatePeerId(rawPeerId) {
  if (typeof rawPeerId !== "string") {
    return { ok: false, error: "peerId must be a string" };
  }
  const trimmed = rawPeerId.trim();
  if (!PEER_ID_PATTERN.test(trimmed)) {
    return { ok: false, error: "peerId must match /^[a-zA-Z0-9._-]{1,32}$/" };
  }
  return { ok: true, peerId: trimmed };
}

/**
 * Validate and sanitize an ephemeral WebRTC signaling envelope.
 * @param {unknown} rawBody
 * @returns {import("./signaling-guard.d.ts").SignalValidationResult}
 */
export function validateSignalEnvelope(rawBody) {
  if (!rawBody || typeof rawBody !== "object" || Array.isArray(rawBody)) {
    return { ok: false, status: 400, error: "Signal payload must be a JSON object" };
  }

  const record = /** @type {Record<string, unknown>} */ (rawBody);
  const keys = Object.keys(record);
  for (const key of keys) {
    if (FORBIDDEN_DATA_KEYS.has(key)) {
      return {
        ok: false,
        status: 422,
        error:
          "Signaling boundary violation: task/CRDT payloads are prohibited on the signaling plane; transmit task state over P2P RTCDataChannel.",
      };
    }
    if (!ALLOWED_TOP_KEYS.has(key)) {
      return {
        ok: false,
        status: 400,
        error: `Unexpected signaling field "${key}". Allowed fields: fromPeer, toPeer, type, sdp, candidate, reason.`,
      };
    }
  }

  const fromRes = validatePeerId(record.fromPeer);
  if (!fromRes.ok) {
    return { ok: false, status: 400, error: `Invalid fromPeer: ${fromRes.error}` };
  }

  let toPeer = "*";
  if (record.toPeer !== undefined && record.toPeer !== null && record.toPeer !== "*") {
    const toRes = validatePeerId(record.toPeer);
    if (!toRes.ok) {
      return { ok: false, status: 400, error: `Invalid toPeer: ${toRes.error}` };
    }
    toPeer = toRes.peerId;
  }

  const kind = typeof record.type === "string" ? record.type.trim() : "";
  if (!ALLOWED_TYPES.has(kind)) {
    return {
      ok: false,
      status: 400,
      error: 'Signal type must be one of "offer", "answer", "candidate", or "bye"',
    };
  }

  if (kind === "offer" || kind === "answer") {
    const sdpObj = record.sdp;
    if (!sdpObj || typeof sdpObj !== "object" || Array.isArray(sdpObj)) {
      return { ok: false, status: 400, error: `Signal type "${kind}" requires an sdp object` };
    }
    const sdpRec = /** @type {Record<string, unknown>} */ (sdpObj);
    if (sdpRec.type !== kind) {
      return {
        ok: false,
        status: 400,
        error: `sdp.type must match signal type "${kind}"`,
      };
    }
    if (typeof sdpRec.sdp !== "string" || sdpRec.sdp.length === 0 || sdpRec.sdp.length > 65536) {
      return {
        ok: false,
        status: 400,
        error: "sdp.sdp must be a non-empty string up to 65536 bytes",
      };
    }
    return {
      ok: true,
      signal: {
        fromPeer: fromRes.peerId,
        toPeer,
        kind,
        body: {
          type: kind,
          sdp: {
            type: kind,
            sdp: sdpRec.sdp,
          },
        },
      },
    };
  }

  if (kind === "candidate") {
    const cand = record.candidate;
    if (cand === null) {
      return {
        ok: true,
        signal: {
          fromPeer: fromRes.peerId,
          toPeer,
          kind: "candidate",
          body: { type: "candidate", candidate: null },
        },
      };
    }
    if (!cand || typeof cand !== "object" || Array.isArray(cand)) {
      return { ok: false, status: 400, error: "ICE candidate must be an object or null" };
    }
    const candRec = /** @type {Record<string, unknown>} */ (cand);
    if (typeof candRec.candidate !== "string" || candRec.candidate.length > 4096) {
      return {
        ok: false,
        status: 400,
        error: "candidate.candidate must be a string up to 4096 bytes",
      };
    }
    /** @type {import("./signaling-guard.d.ts").SanitizedIceCandidate} */
    const sanitizedCand = {
      candidate: candRec.candidate,
      sdpMid: typeof candRec.sdpMid === "string" || candRec.sdpMid === null ? candRec.sdpMid : null,
      sdpMLineIndex:
        typeof candRec.sdpMLineIndex === "number" && Number.isInteger(candRec.sdpMLineIndex)
          ? candRec.sdpMLineIndex
          : null,
      usernameFragment:
        typeof candRec.usernameFragment === "string" || candRec.usernameFragment === null
          ? candRec.usernameFragment
          : null,
    };
    return {
      ok: true,
      signal: {
        fromPeer: fromRes.peerId,
        toPeer,
        kind: "candidate",
        body: {
          type: "candidate",
          candidate: sanitizedCand,
        },
      },
    };
  }

  const reason =
    typeof record.reason === "string" ? record.reason.trim().slice(0, 128) : "peer-closed";
  return {
    ok: true,
    signal: {
      fromPeer: fromRes.peerId,
      toPeer,
      kind: "bye",
      body: {
        type: "bye",
        reason,
      },
    },
  };
}
