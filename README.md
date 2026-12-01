# WebRTC Agent Swarm

Interactive Web + Edge prototype demonstrating ephemeral WebRTC signaling via a Cloudflare SQLite Durable Object (`SwarmSignaling`) paired with peer-to-peer LWW-Element-Set / G-Log CRDT synchronization over `RTCDataChannel`, single-leader coordination via the Web Locks API, and local persistence in IndexedDB (`swarm_crdt_db`).

Motivating essays:
- [Agent, do my agent loop](https://aifoc.us/agent-do-my-agent-loop/)
- [Super Apps](https://aifoc.us/super-apps/)

Primary specifications:
- [`RTCDataChannel` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/RTCDataChannel)
- [`Web Locks API` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/Web_Locks_API)
- [`IndexedDB API` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/IndexedDB_API)

## Architecture

- **`public/lib/crdt-log.js`** (+ `.d.ts`): Pure ordered G-Log / LWW-Element-Set CRDT with canonical object normalization, Lamport clock tie-breaking, deterministic SHA-256 log digests (`computeLogDigest`), and room slug validation (`validateRoomId`).
- **`public/lib/signaling-guard.js`** (+ `.d.ts`): Validates WebRTC SDP/ICE signaling envelopes and rejects task or CRDT payloads on the signaling plane (`422 Unprocessable Entity`).
- **`src/worker.ts`**: Cloudflare Worker and `SwarmSignaling` SQLite Durable Object (`POST /api/room/:roomId/signal`, `GET /api/room/:roomId/signals`, `DELETE /api/room/:roomId/signals`, `GET /api/room/:roomId/status`) with 120s ephemeral TTL and automatic alarm cleanup.
- **`public/index.html`, `public/styles.css`, `public/app.js`**: Peer A host workbench and `/?peer=b&room=...&embed=1` embedded Peer B workbench running two independent `RTCPeerConnection` instances, partitioned `swarm_crdt_db` IndexedDB storage, and shared-origin `navigator.locks.request("swarm-leader-" + roomId, { ifAvailable: true })` coordination.

## Verification

```sh
npm install
npm run check
```

`npm run check` runs:
1. `tsc --noEmit`
2. `node --test tests/*.test.mjs`
3. `npx wrangler deploy --dry-run`
