import { DurableObject } from "cloudflare:workers";
import type { ValidatedSignal } from "../public/lib/signaling-guard.js";
import {
  SwarmSignalingStore,
  handleApiRequest,
  resolveAppAssetPath,
  type ClearSignalsResult,
  type GetSignalsResult,
  type PostSignalResult,
  type RoomStatusResult,
  type SqlStorageLike,
} from "./signaling-core.ts";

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

function withSecurityHeaders(response: Response, noStore = false): Response {
  const headers = new Headers(response.headers);
  headers.set("Content-Security-Policy", CSP_POLICY);
  headers.set("X-Content-Type-Options", "nosniff");
  headers.set("Referrer-Policy", "strict-origin-when-cross-origin");
  headers.set("X-Swarm-Architecture", "ephemeral-signaling-only");
  headers.set("Cache-Control", noStore ? "no-store" : "no-cache");
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

function jsonResponse(
  data: unknown,
  status = 200,
  extraHeaders?: Record<string, string>
): Response {
  const headers = new Headers({
    "Content-Type": "application/json; charset=utf-8",
  });
  if (extraHeaders) {
    for (const [key, value] of Object.entries(extraHeaders)) {
      headers.set(key, value);
    }
  }
  return withSecurityHeaders(
    Response.json(data, {
      status,
      headers,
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
  private readonly store: SwarmSignalingStore;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.store = new SwarmSignalingStore({
      sql: this.ctx.storage.sql as unknown as SqlStorageLike,
      setAlarm: (scheduledTime) => this.ctx.storage.setAlarm(scheduledTime),
      deleteAlarm: () => this.ctx.storage.deleteAlarm(),
    });
    ctx.blockConcurrencyWhile(async () => {
      this.store.initSchema();
    });
  }

  async postSignal(roomId: string, signal: ValidatedSignal): Promise<PostSignalResult> {
    return this.store.postSignal(roomId, signal);
  }

  async getSignals(
    roomId: string,
    params: { forPeer: string; afterSeq: number }
  ): Promise<GetSignalsResult> {
    return this.store.getSignals(roomId, params);
  }

  async getStatus(roomId: string): Promise<RoomStatusResult> {
    return this.store.getStatus(roomId);
  }

  async clearSignals(roomId: string): Promise<ClearSignalsResult> {
    return this.store.clearSignals(roomId);
  }

  async alarm(): Promise<void> {
    await this.store.alarm();
  }
}

export default {
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    try {
      if (url.pathname.startsWith("/api/")) {
        return await handleApiRequest(request, url, env.SWARM_SIGNALING, jsonResponse);
      }

      const appAssetPath = resolveAppAssetPath(url.pathname);
      const assetRequest = appAssetPath
        ? new Request(new URL(appAssetPath, url.origin).toString(), {
            method: request.method,
            headers: request.headers,
          })
        : request;
      const assetResponse = await env.ASSETS.fetch(assetRequest);
      if (
        url.pathname === "/" &&
        url.searchParams.get("embed") === "1" &&
        assetResponse.ok &&
        assetResponse.headers.get("Content-Type")?.includes("text/html")
      ) {
        const isPeerEmbed = url.searchParams.get("peer") === "b";
        const rewritten = new HTMLRewriter()
          .on("html", {
            element(element) {
              element.setAttribute("data-embed", "1");
              if (isPeerEmbed) {
                element.setAttribute("class", "is-embed is-peer-embed");
              }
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
