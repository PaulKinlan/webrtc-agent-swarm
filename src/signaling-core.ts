import { validateRoomId } from "../public/lib/crdt-log.js";
import {
  validatePeerId,
  validateSignalEnvelope,
  type ValidatedSignal,
} from "../public/lib/signaling-guard.js";

export const SIGNAL_TTL_MS = 120_000;
export const MAX_ROOM_SIGNALS = 200;
export const MAX_SIGNAL_BODY_BYTES = 72 * 1024;

const SAFE_SQL_IDENTIFIER = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

export interface SqlCursorLike<T> {
  one(): T;
  toArray(): T[];
}

export interface SqlStorageLike {
  exec<T extends Record<string, unknown> = Record<string, unknown>>(
    query: string,
    ...bindings: unknown[]
  ): SqlCursorLike<T>;
}

export interface SignalingStorageAdapter {
  sql: SqlStorageLike;
  setAlarm(scheduledTime: number): Promise<void>;
  deleteAlarm(): Promise<void>;
  now?: () => number;
  log?: (entry: Record<string, unknown>) => void;
}

type SignalRow = Record<string, unknown> & {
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

export interface StorageIntrospection {
  sqliteTables: string[];
  nonSignalTables: string[];
  activeSignalCount: number;
  serverTaskStorage: number;
}

export interface PostSignalResult {
  roomId: string;
  seq: number;
  fromPeer: string;
  toPeer: string;
  kind: string;
  createdAt: number;
  expiresAt: number;
  activeSignalCount: number;
  serverTaskStorage: number;
  sqliteTables: string[];
}

export interface GetSignalsResult {
  roomId: string;
  forPeer: string;
  afterSeq: number;
  latestSeq: number;
  signals: StoredSignalRecord[];
  activeSignalCount: number;
  serverTaskStorage: number;
  sqliteTables: string[];
  ttlMs: number;
}

export interface RoomStatusResult {
  roomId: string;
  activeSignalCount: number;
  serverTaskStorage: number;
  sqliteTables: string[];
  nonSignalTables: string[];
  signalingOnly: boolean;
  ttlMs: number;
}

export interface ClearSignalsResult {
  roomId: string;
  cleared: true;
  deletedCount: number;
  serverTaskStorage: number;
  sqliteTables: string[];
}

export interface SignalingStubLike {
  postSignal(roomId: string, signal: ValidatedSignal): Promise<PostSignalResult>;
  getSignals(
    roomId: string,
    params: { forPeer: string; afterSeq: number }
  ): Promise<GetSignalsResult>;
  getStatus(roomId: string): Promise<RoomStatusResult>;
  clearSignals(roomId: string): Promise<ClearSignalsResult>;
}

export interface SignalingNamespaceLike {
  idFromName(name: string): unknown;
  get(id: unknown): SignalingStubLike;
}

/**
 * Runtime-agnostic SQLite signaling store backing the SwarmSignaling Durable Object.
 * Uses live sqlite_master and COUNT(*) introspection to verify zero non-signaling
 * task tables or rows exist on the server.
 */
export class SwarmSignalingStore {
  private readonly sql: SqlStorageLike;
  private readonly setAlarm: (scheduledTime: number) => Promise<void>;
  private readonly deleteAlarm: () => Promise<void>;
  private readonly now: () => number;
  private readonly log: (entry: Record<string, unknown>) => void;

  constructor(adapter: SignalingStorageAdapter) {
    this.sql = adapter.sql;
    this.setAlarm = adapter.setAlarm;
    this.deleteAlarm = adapter.deleteAlarm;
    this.now = adapter.now ?? (() => Date.now());
    this.log =
      adapter.log ??
      ((entry) => {
        console.log(JSON.stringify(entry));
      });
  }

  initSchema(): void {
    this.sql.exec(`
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
  }

  private pruneExpired(now: number): void {
    this.sql.exec("DELETE FROM signals WHERE expires_at <= ?", now);
  }

  private countActiveSignals(): number {
    const row = this.sql
      .exec<{ count: number }>("SELECT COUNT(*) AS count FROM signals")
      .one();
    return Number(row?.count ?? 0);
  }

  introspectStorage(): StorageIntrospection {
    const tableRows = this.sql
      .exec<{ name: string }>(
        `SELECT name
         FROM sqlite_master
         WHERE type = 'table'
           AND name NOT LIKE 'sqlite_%'
           AND name NOT LIKE '_cf_%'
         ORDER BY name ASC`
      )
      .toArray();

    const sqliteTables = tableRows
      .map((row) => String(row.name))
      .filter((name) => name.length > 0);
    const nonSignalTables = sqliteTables.filter((name) => name !== "signals");

    let nonSignalRowTotal = 0;
    for (const tableName of nonSignalTables) {
      if (!SAFE_SQL_IDENTIFIER.test(tableName)) continue;
      const countRow = this.sql
        .exec<{ count: number }>(`SELECT COUNT(*) AS count FROM "${tableName}"`)
        .one();
      nonSignalRowTotal += Number(countRow?.count ?? 0);
    }

    return {
      sqliteTables,
      nonSignalTables,
      activeSignalCount: this.countActiveSignals(),
      serverTaskStorage: nonSignalRowTotal,
    };
  }

  async postSignal(roomId: string, signal: ValidatedSignal): Promise<PostSignalResult> {
    const now = this.now();
    const expiresAt = now + SIGNAL_TTL_MS;
    this.pruneExpired(now);

    const inserted = this.sql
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
      this.sql.exec(
        `DELETE FROM signals
         WHERE seq IN (SELECT seq FROM signals ORDER BY seq ASC LIMIT ?)`,
        overflow
      );
    }

    await this.setAlarm(expiresAt);

    this.log({
      event: "signal_relayed",
      roomId,
      seq: inserted.seq,
      kind: signal.kind,
      fromPeer: signal.fromPeer,
      toPeer: signal.toPeer,
    });

    const storage = this.introspectStorage();
    return {
      roomId,
      seq: inserted.seq,
      fromPeer: signal.fromPeer,
      toPeer: signal.toPeer,
      kind: signal.kind,
      createdAt: now,
      expiresAt,
      activeSignalCount: storage.activeSignalCount,
      serverTaskStorage: storage.serverTaskStorage,
      sqliteTables: storage.sqliteTables,
    };
  }

  async getSignals(
    roomId: string,
    params: { forPeer: string; afterSeq: number }
  ): Promise<GetSignalsResult> {
    const now = this.now();
    this.pruneExpired(now);

    const rows =
      params.forPeer === "*"
        ? this.sql
            .exec<SignalRow>(
              `SELECT seq, from_peer, to_peer, kind, body_json, created_at, expires_at
               FROM signals
               WHERE seq > ?
               ORDER BY seq ASC
               LIMIT 100`,
              params.afterSeq
            )
            .toArray()
        : this.sql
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

    const latestRow = this.sql
      .exec<{ latest: number | null }>("SELECT MAX(seq) AS latest FROM signals")
      .one();

    const latestSeq =
      signals.length > 0
        ? signals[signals.length - 1].seq
        : Math.max(params.afterSeq, Number(latestRow?.latest ?? 0));

    const storage = this.introspectStorage();
    return {
      roomId,
      forPeer: params.forPeer,
      afterSeq: params.afterSeq,
      latestSeq,
      signals,
      activeSignalCount: storage.activeSignalCount,
      serverTaskStorage: storage.serverTaskStorage,
      sqliteTables: storage.sqliteTables,
      ttlMs: SIGNAL_TTL_MS,
    };
  }

  async getStatus(roomId: string): Promise<RoomStatusResult> {
    this.pruneExpired(this.now());
    const storage = this.introspectStorage();
    return {
      roomId,
      activeSignalCount: storage.activeSignalCount,
      serverTaskStorage: storage.serverTaskStorage,
      sqliteTables: storage.sqliteTables,
      nonSignalTables: storage.nonSignalTables,
      signalingOnly: storage.nonSignalTables.length === 0 && storage.serverTaskStorage === 0,
      ttlMs: SIGNAL_TTL_MS,
    };
  }

  async clearSignals(roomId: string): Promise<ClearSignalsResult> {
    const deletedCount = this.countActiveSignals();
    this.sql.exec("DELETE FROM signals");
    await this.deleteAlarm();

    this.log({
      event: "signals_cleared",
      roomId,
      deletedCount,
    });

    const storage = this.introspectStorage();
    return {
      roomId,
      cleared: true,
      deletedCount,
      serverTaskStorage: storage.serverTaskStorage,
      sqliteTables: storage.sqliteTables,
    };
  }

  async alarm(): Promise<void> {
    const now = this.now();
    this.pruneExpired(now);
    const nextRow = this.sql
      .exec<{ next_expiry: number | null }>("SELECT MIN(expires_at) AS next_expiry FROM signals")
      .one();
    if (nextRow?.next_expiry && nextRow.next_expiry > now) {
      await this.setAlarm(nextRow.next_expiry);
    }
  }
}

export async function parseBoundedJson(
  request: Request
): Promise<{ ok: true; body: unknown } | { ok: false; status: number; error: string }> {
  const contentLength = request.headers.get("Content-Length");
  if (contentLength !== null) {
    const declared = Number(contentLength);
    if (Number.isFinite(declared) && declared > MAX_SIGNAL_BODY_BYTES) {
      return { ok: false, status: 413, error: "Signal payload exceeds 72 KB limit" };
    }
  }

  const rawText = await request.text();
  const utf8ByteLength = new TextEncoder().encode(rawText).byteLength;
  if (utf8ByteLength > MAX_SIGNAL_BODY_BYTES) {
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

/**
 * Map RelayDesk app URLs to the static asset that serves them, so `/app`,
 * `/app/` and `/app/index.html` all return HTTP 200 (never a trailing-slash redirect).
 * Returns null for every other path.
 */
export function resolveAppAssetPath(pathname: string): string | null {
  if (pathname === "/app" || pathname === "/app/" || pathname === "/app/index.html") {
    return "/app/";
  }
  return null;
}

export async function handleApiRequest(
  request: Request,
  url: URL,
  signalingNamespace: SignalingNamespaceLike,
  respondJson: (data: unknown, status?: number, extraHeaders?: Record<string, string>) => Response
): Promise<Response> {
  if (url.pathname === "/api/health") {
    if (request.method === "GET" || request.method === "HEAD") {
      const payload = {
        ok: true,
        service: "webrtc-agent-swarm",
        signalingOnly: true,
        ttlMs: SIGNAL_TTL_MS,
        maxRoomSignals: MAX_ROOM_SIGNALS,
      };
      const response = respondJson(payload, 200);
      if (request.method === "HEAD") {
        return new Response(null, {
          status: response.status,
          statusText: response.statusText,
          headers: response.headers,
        });
      }
      return response;
    }
    return respondJson({ error: "Method not allowed; use GET or HEAD" }, 405, {
      Allow: "GET, HEAD",
    });
  }

  const roomMatch = /^\/api\/room\/([^/]+)\/(signal|signals|status)$/.exec(url.pathname);
  if (!roomMatch) {
    return respondJson({ error: "API route not found" }, 404);
  }

  let decodedRoomId: string;
  try {
    decodedRoomId = decodeURIComponent(roomMatch[1]);
  } catch {
    return respondJson({ error: "Malformed roomId encoding" }, 400);
  }

  const roomValidation = validateRoomId(decodedRoomId);
  if (!roomValidation.ok) {
    return respondJson({ error: roomValidation.error }, 400);
  }

  const roomId = roomValidation.roomId;
  const action = roomMatch[2];
  const stubId = signalingNamespace.idFromName(roomId);
  const stub = signalingNamespace.get(stubId);

  if (action === "signal") {
    if (request.method !== "POST") {
      return respondJson({ error: "Method not allowed; use POST" }, 405, { Allow: "POST" });
    }
    const parsed = await parseBoundedJson(request);
    if (!parsed.ok) {
      return respondJson({ error: parsed.error }, parsed.status);
    }
    const validated = validateSignalEnvelope(parsed.body);
    if (!validated.ok) {
      return respondJson({ error: validated.error }, validated.status);
    }
    const result = await stub.postSignal(roomId, validated.signal);
    return respondJson(result, 201);
  }

  if (action === "signals") {
    if (request.method === "GET") {
      const rawForPeer = url.searchParams.get("forPeer") ?? "*";
      let forPeer = "*";
      if (rawForPeer !== "*") {
        const peerCheck = validatePeerId(rawForPeer);
        if (!peerCheck.ok) {
          return respondJson({ error: `Invalid forPeer: ${peerCheck.error}` }, 400);
        }
        forPeer = peerCheck.peerId;
      }

      const rawAfterSeq = url.searchParams.get("afterSeq") ?? "0";
      const parsedSeq = Number(rawAfterSeq);
      const afterSeq = Number.isInteger(parsedSeq) && parsedSeq >= 0 ? parsedSeq : -1;
      if (afterSeq < 0) {
        return respondJson({ error: "afterSeq must be a non-negative integer" }, 400);
      }

      const result = await stub.getSignals(roomId, { forPeer, afterSeq });
      return respondJson(result, 200);
    }

    if (request.method === "DELETE") {
      const result = await stub.clearSignals(roomId);
      return respondJson(result, 200);
    }

    return respondJson({ error: "Method not allowed; use GET or DELETE" }, 405, {
      Allow: "GET, DELETE",
    });
  }

  if (action === "status") {
    if (request.method !== "GET") {
      return respondJson({ error: "Method not allowed; use GET" }, 405, { Allow: "GET" });
    }
    const status = await stub.getStatus(roomId);
    return respondJson(status, 200);
  }

  return respondJson({ error: "API route not found" }, 404);
}
