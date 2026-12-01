import { DurableObject } from "cloudflare:workers";
import { validateRoomId } from "../public/lib/crdt-log.js";
import {
  validatePeerId,
  validateSignalEnvelope,
  type ValidatedSignal,
} from "../public/lib/signaling-guard.js";

const SIGNAL_TTL_MS = 120_000;
const MAX_ROOM_SIGNALS = 200;
const MAX_SIGNAL_BODY_BYTES = 72 * 1024;

const CSP_POLICY = [
  "default-src 'self'",
  "script-src 'self'",
  "style-src 'self' https://fonts.googleapis.com",
  "font-src 'self' https://fonts.gstatic.com",
  "img-src 'self' data:",
  "connect-src 'self'",
  "frame-src 'self'",
  "frame-ancestors 'self' https://aifoc.us https://*.aifoc.us http://localhost:* http://127.0.0.1:*",
  "object-src 'none'",
  "base-uri 'self'",
  "form-action 'self'",
].join("; ");

type SignalRow = Record<string, SqlStorageValue> & {
  seq: number;
  from_peer: string;
  to_peer: string;
  kind: string;
  body_json: string;
  created_at: number;
  expires_at: number;
};

export interface StoredSignalRecord {
  seq: number;
  fromPeer: string;
  toPeer: string;
  kind: string;
  body: unknown;
  createdAt: number;
  expiresAt: number;
}

function withSecurityHeaders(response: Response, noStore = false): Response {
  const headers = new Headers(response.headers);
  headers.set("Content-Security-Policy", CSP_POLICY);
  headers.set("X-Content-Type-Options", "nosniff");
  headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
  headers.set("X-Swarm-Architecture", "ephemeral-signaling-only");
  if (noStore) {
    headers.set("Cache-Control", "no-store");
  }
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

function jsonResponse(data: unknown, status = 200): Response {
  return withSecurityHeaders(
    Response.json(data, {
      status,
      headers: {
        "Content-Type": "application/json; charset=utf-8",
      },
    }),
    true
  );
}

/**
 * Ephemeral WebRTC SDP + ICE signaling room backed by SQLite in a Durable Object.
 * Strictly prohibits storing task or CRDT payloads; all task synchronization
 * happens directly peer-to-peer over RTCDataChannel.
 */
export class SwarmSignaling extends DurableObject<Env> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS signals (
          seq INTEGER PRIMARY KEY AUTOINCREMENT,
          from_peer TEXT NOT NULL,
          to_peer TEXT NOT NULL,
          kind TEXT NOT NULL,
          body_json TEXT NOT NULL,
          created_at INTEGER NOT NULL,
          expires_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_signals_expires ON signals(expires_at);
      `);
    });
  }

  private pruneExpired(now: number): void {
    this.ctx.storage.sql.exec("DELETE FROM signals WHERE expires_at <= ?", now);
  }

  private countActiveSignals(): number {
    const row = this.ctx.storage.sql
      .exec<{ count: number }>("SELECT COUNT(*) AS count FROM signals")
      .one();
    return Number(row?.count ?? 0);
  }

  async postSignal(
    roomId: string,
    signal: ValidatedSignal
  ): Promise<{
    roomId: string;
    seq: number;
    fromPeer: string;
    toPeer: string;
    kind: string;
    createdAt: number;
    expiresAt: number;
    activeSignalCount: number;
    serverTaskStorage: 0;
  }> {
    const now = Date.now();
    const expiresAt = now + SIGNAL_TTL_MS;
    this.pruneExpired(now);

    const inserted = this.ctx.storage.sql
      .exec<{ seq: number }>(
        `INSERT INTO signals (from_peer, to_peer, kind, body_json, created_at, expires_at)
         VALUES (?, ?, ?, ?, ?, ?)
         RETURNING seq`,
        signal.fromPeer,
        signal.toPeer,
        signal.kind,
        JSON.stringify(signal.body),
        now,
        expiresAt
      )
      .one();

    const activeCount = this.countActiveSignals();
    if (activeCount > MAX_ROOM_SIGNALS) {
      const overflow = activeCount - MAX_ROOM_SIGNALS;
      this.ctx.storage.sql.exec(
        `DELETE FROM signals
         WHERE seq IN (SELECT seq FROM signals ORDER BY seq ASC LIMIT ?)`,
        overflow
      );
    }

    await this.ctx.storage.setAlarm(expiresAt);

    console.log(
      JSON.stringify({
        event: "signal_relayed",
        roomId,
        seq: inserted.seq,
        kind: signal.kind,
        fromPeer: signal.fromPeer,
        toPeer: signal.toPeer,
      })
    );

    return {
      roomId,
      seq: inserted.seq,
      fromPeer: signal.fromPeer,
      toPeer: signal.toPeer,
      kind: signal.kind,
      createdAt: now,
      expiresAt,
      activeSignalCount: this.countActiveSignals(),
      serverTaskStorage: 0,
    };
  }

  async getSignals(
    roomId: string,
    params: { forPeer: string; afterSeq: number }
  ): Promise<{
    roomId: string;
    forPeer: string;
    afterSeq: number;
    latestSeq: number;
    signals: StoredSignalRecord[];
    activeSignalCount: number;
    serverTaskStorage: 0;
    ttlMs: number;
  }> {
    const now = Date.now();
    this.pruneExpired(now);

    const rows =
      params.forPeer === "*"
        ? this.ctx.storage.sql
            .exec<SignalRow>(
              `SELECT seq, from_peer, to_peer, kind, body_json, created_at, expires_at
               FROM signals
               WHERE seq > ?
               ORDER BY seq ASC
               LIMIT 100`,
              params.afterSeq
            )
            .toArray()
        : this.ctx.storage.sql
            .exec<SignalRow>(
              `SELECT seq, from_peer, to_peer, kind, body_json, created_at, expires_at
               FROM signals
               WHERE seq > ?
                 AND from_peer != ?
                 AND (to_peer = '*' OR to_peer = ?)
               ORDER BY seq ASC
               LIMIT 100`,
              params.afterSeq,
              params.forPeer,
              params.forPeer
            )
            .toArray();

    const signals: StoredSignalRecord[] = rows.map((row) => ({
      seq: row.seq,
      fromPeer: row.from_peer,
      toPeer: row.to_peer,
      kind: row.kind,
      body: JSON.parse(row.body_json),
      createdAt: row.created_at,
      expiresAt: row.expires_at,
    }));

    const latestRow = this.ctx.storage.sql
      .exec<{ latest: number | null }>("SELECT MAX(seq) AS latest FROM signals")
      .one();

    const latestSeq =
      signals.length > 0
        ? signals[signals.length - 1].seq
        : Math.max(params.afterSeq, Number(latestRow?.latest ?? 0));

    return {
      roomId,
      forPeer: params.forPeer,
      afterSeq: params.afterSeq,
      latestSeq,
      signals,
      activeSignalCount: this.countActiveSignals(),
      serverTaskStorage: 0,
      ttlMs: SIGNAL_TTL_MS,
    };
  }

  async getStatus(roomId: string): Promise<{
    roomId: string;
    activeSignalCount: number;
    serverTaskStorage: 0;
    signalingOnly: true;
    ttlMs: number;
  }> {
    this.pruneExpired(Date.now());
    return {
      roomId,
      activeSignalCount: this.countActiveSignals(),
      serverTaskStorage: 0,
      signalingOnly: true,
      ttlMs: SIGNAL_TTL_MS,
    };
  }

  async clearSignals(roomId: string): Promise<{
    roomId: string;
    cleared: true;
    deletedCount: number;
    serverTaskStorage: 0;
  }> {
    const deletedCount = this.countActiveSignals();
    this.ctx.storage.sql.exec("DELETE FROM signals");
    await this.ctx.storage.deleteAlarm();

    console.log(
      JSON.stringify({
        event: "signals_cleared",
        roomId,
        deletedCount,
      })
    );

    return {
      roomId,
      cleared: true,
      deletedCount,
      serverTaskStorage: 0,
    };
  }

  async alarm(): Promise<void> {
    const now = Date.now();
    this.pruneExpired(now);
    const nextRow = this.ctx.storage.sql
      .exec<{ next_expiry: number | null }>("SELECT MIN(expires_at) AS next_expiry FROM signals")
      .one();
    if (nextRow?.next_expiry && nextRow.next_expiry > now) {
      await this.ctx.storage.setAlarm(nextRow.next_expiry);
    }
  }
}

async function parseBoundedJson(request: Request): Promise<
  { ok: true; body: unknown } | { ok: false; status: number; error: string }
> {
  const contentLength = request.headers.get("Content-Length");
  if (contentLength !== null) {
    const declared = Number(contentLength);
    if (Number.isFinite(declared) && declared > MAX_SIGNAL_BODY_BYTES) {
      return { ok: false, status: 413, error: "Signal payload exceeds 72 KB limit" };
    }
  }

  const rawText = await request.text();
  if (rawText.length > MAX_SIGNAL_BODY_BYTES) {
    return { ok: false, status: 413, error: "Signal payload exceeds 72 KB limit" };
  }
  if (!rawText.trim()) {
    return { ok: false, status: 400, error: "Request body must not be empty" };
  }

  try {
    return { ok: true, body: JSON.parse(rawText) };
  } catch {
    return { ok: false, status: 400, error: "Request body must be valid JSON" };
  }
}

async function handleApiRequest(request: Request, url: URL, env: Env): Promise<Response> {
  if (url.pathname === "/api/health" && request.method === "GET") {
    return jsonResponse({
      ok: true,
      service: "webrtc-agent-swarm",
      signalingOnly: true,
      serverTaskStorage: 0,
      ttlMs: SIGNAL_TTL_MS,
    });
  }

  const roomMatch = /^\/api\/room\/([^/]+)\/(signal|signals|status)$/.exec(url.pathname);
  if (!roomMatch) {
    return jsonResponse({ error: "API route not found" }, 404);
  }

  let decodedRoomId: string;
  try {
    decodedRoomId = decodeURIComponent(roomMatch[1]);
  } catch {
    return jsonResponse({ error: "Malformed roomId encoding" }, 400);
  }

  const roomValidation = validateRoomId(decodedRoomId);
  if (!roomValidation.ok) {
    return jsonResponse({ error: roomValidation.error }, 400);
  }

  const roomId = roomValidation.roomId;
  const action = roomMatch[2];
  const stubId = env.SWARM_SIGNALING.idFromName(roomId);
  const stub = env.SWARM_SIGNALING.get(stubId);

  if (action === "signal") {
    if (request.method !== "POST") {
      return jsonResponse({ error: "Method not allowed; use POST" }, 405);
    }
    const parsed = await parseBoundedJson(request);
    if (!parsed.ok) {
      return jsonResponse({ error: parsed.error }, parsed.status);
    }
    const validated = validateSignalEnvelope(parsed.body);
    if (!validated.ok) {
      return jsonResponse({ error: validated.error }, validated.status);
    }
    const result = await stub.postSignal(roomId, validated.signal);
    return jsonResponse(result, 201);
  }

  if (action === "signals") {
    if (request.method === "GET") {
      const rawForPeer = url.searchParams.get("forPeer") ?? "*";
      let forPeer = "*";
      if (rawForPeer !== "*") {
        const peerCheck = validatePeerId(rawForPeer);
        if (!peerCheck.ok) {
          return jsonResponse({ error: `Invalid forPeer: ${peerCheck.error}` }, 400);
        }
        forPeer = peerCheck.peerId;
      }

      const rawAfterSeq = url.searchParams.get("afterSeq") ?? "0";
      const parsedSeq = Number(rawAfterSeq);
      const afterSeq =
        Number.isInteger(parsedSeq) && parsedSeq >= 0 ? parsedSeq : -1;
      if (afterSeq < 0) {
        return jsonResponse({ error: "afterSeq must be a non-negative integer" }, 400);
      }

      const result = await stub.getSignals(roomId, { forPeer, afterSeq });
      return jsonResponse(result, 200);
    }

    if (request.method === "DELETE") {
      const result = await stub.clearSignals(roomId);
      return jsonResponse(result, 200);
    }

    return jsonResponse({ error: "Method not allowed; use GET or DELETE" }, 405);
  }

  if (action === "status") {
    if (request.method !== "GET") {
      return jsonResponse({ error: "Method not allowed; use GET" }, 405);
    }
    const status = await stub.getStatus(roomId);
    return jsonResponse(status, 200);
  }

  return jsonResponse({ error: "API route not found" }, 404);
}

export default {
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    try {
      if (url.pathname.startsWith("/api/")) {
        return await handleApiRequest(request, url, env);
      }

      const assetResponse = await env.ASSETS.fetch(request);
      if (
        url.pathname === "/" &&
        url.searchParams.get("embed") === "1" &&
        assetResponse.ok &&
        assetResponse.headers.get("Content-Type")?.includes("text/html")
      ) {
        const rewritten = new HTMLRewriter()
          .on("html", {
            element(element) {
              element.setAttribute("class", "is-embed");
            },
          })
          .transform(assetResponse);
        return withSecurityHeaders(rewritten);
      }
      return withSecurityHeaders(assetResponse);
    } catch (error) {
      console.error(
        JSON.stringify({
          event: "worker_error",
          path: url.pathname,
          method: request.method,
          error: error instanceof Error ? error.message : String(error),
        })
      );
      return jsonResponse({ error: "Internal signaling worker error" }, 500);
    }
  },
} satisfies ExportedHandler<Env>;
