/**
 * Pure WebRTC RTCStatsReport parser for ICE candidate-pair telemetry.
 * Classifies active local/remote candidates (host, srflx, prflx, relay),
 * transport protocol, and round-trip time so peers can observe whether
 * direct UDP succeeded or a TURN relay was required.
 */

const KNOWN_CANDIDATE_TYPES = new Set(["host", "srflx", "prflx", "relay"]);

/**
 * @param {unknown} rawType
 * @returns {"host" | "srflx" | "prflx" | "relay" | "unknown"}
 */
function normalizeCandidateType(rawType) {
  if (typeof rawType !== "string") return "unknown";
  const lowered = rawType.trim().toLowerCase();
  if (KNOWN_CANDIDATE_TYPES.has(lowered)) {
    return /** @type {"host" | "srflx" | "prflx" | "relay"} */ (lowered);
  }
  return "unknown";
}

/**
 * @param {unknown} rawProtocol
 * @returns {"udp" | "tcp" | "unknown"}
 */
function normalizeProtocol(rawProtocol) {
  if (typeof rawProtocol !== "string") return "unknown";
  const lowered = rawProtocol.trim().toLowerCase();
  if (lowered === "udp" || lowered === "tcp") {
    return lowered;
  }
  return "unknown";
}

/**
 * @param {Iterable<Record<string, unknown>> | { values(): Iterable<Record<string, unknown>> } | null | undefined} statsInput
 * @returns {import("./ice-stats.d.ts").IceTelemetrySummary}
 */
export function summarizeIceStats(statsInput) {
  const gatheredLocalTypes = { host: 0, srflx: 0, prflx: 0, relay: 0 };
  if (!statsInput) {
    return {
      hasActivePair: false,
      localCandidateType: "unknown",
      remoteCandidateType: "unknown",
      protocol: "unknown",
      rttMs: null,
      bytesSent: 0,
      bytesReceived: 0,
      usesRelay: false,
      directP2p: false,
      gatheredLocalTypes,
      summary: "No active ICE pair",
    };
  }

  /** @type {Iterable<Record<string, unknown>>} */
  const iterable =
    typeof (/** @type {{ values?: unknown }} */ (statsInput)).values === "function"
      ? /** @type {{ values(): Iterable<Record<string, unknown>> }} */ (statsInput).values()
      : /** @type {Iterable<Record<string, unknown>>} */ (statsInput);

  /** @type {Map<string, Record<string, unknown>>} */
  const localCandidates = new Map();
  /** @type {Map<string, Record<string, unknown>>} */
  const remoteCandidates = new Map();
  /** @type {Map<string, Record<string, unknown>>} */
  const candidatePairs = new Map();
  /** @type {string | null} */
  let selectedPairId = null;

  for (const stat of iterable) {
    if (!stat || typeof stat !== "object") continue;
    const type = stat.type;
    const id = typeof stat.id === "string" ? stat.id : null;

    if (type === "transport" && typeof stat.selectedCandidatePairId === "string") {
      selectedPairId = stat.selectedCandidatePairId;
    } else if (type === "local-candidate" && id) {
      localCandidates.set(id, stat);
      const cType = normalizeCandidateType(stat.candidateType);
      if (cType !== "unknown") {
        gatheredLocalTypes[cType] += 1;
      }
    } else if (type === "remote-candidate" && id) {
      remoteCandidates.set(id, stat);
    } else if (type === "candidate-pair" && id) {
      candidatePairs.set(id, stat);
    }
  }

  /** @type {Record<string, unknown> | null} */
  let activePair = selectedPairId ? candidatePairs.get(selectedPairId) ?? null : null;

  if (!activePair) {
    for (const pair of candidatePairs.values()) {
      if (pair.nominated === true && pair.state === "succeeded") {
        activePair = pair;
        break;
      }
    }
  }

  if (!activePair) {
    for (const pair of candidatePairs.values()) {
      if (pair.state === "succeeded") {
        activePair = pair;
        break;
      }
    }
  }

  if (!activePair) {
    const gatheredParts = Object.entries(gatheredLocalTypes)
      .filter(([, count]) => count > 0)
      .map(([kind, count]) => `${kind}:${count}`);
    return {
      hasActivePair: false,
      localCandidateType: "unknown",
      remoteCandidateType: "unknown",
      protocol: "unknown",
      rttMs: null,
      bytesSent: 0,
      bytesReceived: 0,
      usesRelay: false,
      directP2p: false,
      gatheredLocalTypes,
      summary:
        gatheredParts.length > 0
          ? `Gathering (${gatheredParts.join(", ")})`
          : "No active ICE pair",
    };
  }

  const localId = typeof activePair.localCandidateId === "string" ? activePair.localCandidateId : "";
  const remoteId =
    typeof activePair.remoteCandidateId === "string" ? activePair.remoteCandidateId : "";
  const localCand = localCandidates.get(localId) ?? null;
  const remoteCand = remoteCandidates.get(remoteId) ?? null;

  const localCandidateType = normalizeCandidateType(localCand?.candidateType);
  const remoteCandidateType = normalizeCandidateType(remoteCand?.candidateType);
  const protocol = normalizeProtocol(localCand?.protocol ?? remoteCand?.protocol);
  const rttMs =
    typeof activePair.currentRoundTripTime === "number" &&
    Number.isFinite(activePair.currentRoundTripTime)
      ? Math.round(activePair.currentRoundTripTime * 10000) / 10
      : null;
  const bytesSent =
    typeof activePair.bytesSent === "number" && Number.isFinite(activePair.bytesSent)
      ? activePair.bytesSent
      : 0;
  const bytesReceived =
    typeof activePair.bytesReceived === "number" && Number.isFinite(activePair.bytesReceived)
      ? activePair.bytesReceived
      : 0;

  const usesRelay = localCandidateType === "relay" || remoteCandidateType === "relay";
  const directP2p =
    !usesRelay && (localCandidateType !== "unknown" || remoteCandidateType !== "unknown");

  const rttPart = rttMs !== null ? ` · ${rttMs.toFixed(1)} ms` : "";
  const pathTag = usesRelay ? " (TURN relay)" : directP2p ? " (direct)" : "";
  const summary = `${localCandidateType} <-> ${remoteCandidateType} · ${protocol}${rttPart}${pathTag}`;

  return {
    hasActivePair: true,
    localCandidateType,
    remoteCandidateType,
    protocol,
    rttMs,
    bytesSent,
    bytesReceived,
    usesRelay,
    directP2p,
    gatheredLocalTypes,
    summary,
  };
}
