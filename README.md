# WebRTC Agent Swarm

Interactive Web + Edge prototype demonstrating ephemeral WebRTC signaling via a Cloudflare SQLite Durable Object (`SwarmSignaling`) paired with peer-to-peer LWW-Element-Set / G-Log CRDT synchronization over `RTCDataChannel`, single-leader coordination via the Web Locks API, and local persistence in IndexedDB (`swarm_crdt_db`).

Motivating essays:
- [Agent, do my agent loop](https://aifoc.us/agent-do-my-agent-loop/)
- [Super Apps](https://aifoc.us/super-apps/)

Primary specifications:
- [`RTCDataChannel` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/RTCDataChannel)
- [`Web Locks API` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/Web_Locks_API)
- [`IndexedDB API` (MDN)](https://developer.mozilla.org/en-US/docs/Web/API/IndexedDB_API)

## Two routes

- **`/` — Protocol explainer + live workbench.** A 5-step workflow diagram (`#swarm-flow`: Brief Handshake → Direct P2P Link → Enqueue Task → Claim & Complete → Offline Split & Merge) sits at the top of the workbench. Every action (`Connect`, `Enqueue`, `Claim`, `+ Note`, `Complete`, offline conflict, `422` guard) highlights its step (`is-active` / `is-pass` / `is-warn`), and selecting a step shows live values from both peers. Four guided demos drive Peer A (Dispatch Desk) and an iframe Peer B (Field Agent) through the lifecycle on a 3-lane RelayDesk board. Digests, ICE stats, IndexedDB, the wire log, architecture, and source snippets are in collapsed `<details>` sections.
- **`/app` — RelayDesk: Zero-Server Field & Incident Dispatch Board.** A clean board (`Queued` | `Claimed (In Progress)` | `Done`) with an outage scenario preset, `Claim` / `+ Note` / `Complete` / `Remove`, a live Field Agent preview (`/app?as=field&room=…&embed=1`) or "Open in Tab 2", and a **Wi-Fi Offline** switch. On reconnect the peers exchange vector-clock deltas and report which edit was kept for cards changed on both sides.

## Architecture

- **`public/lib/crdt-log.js`** (+ `.d.ts`): Pure ordered G-Log / LWW-Element-Set CRDT with canonical object normalization, Lamport clock tie-breaking, deterministic SHA-256 log digests (`computeLogDigest`), and room slug validation (`validateRoomId`).
- **`public/lib/signaling-guard.js`** (+ `.d.ts`): Validates WebRTC SDP/ICE signaling envelopes and rejects task or CRDT payloads on the signaling plane (`422 Unprocessable Entity`).
- **`src/worker.ts`**: Cloudflare Worker and `SwarmSignaling` SQLite Durable Object (`POST /api/room/:roomId/signal`, `GET /api/room/:roomId/signals`, `DELETE /api/room/:roomId/signals`, `GET /api/room/:roomId/status`) with 120s ephemeral TTL and automatic alarm cleanup.
- **`public/lib/swarm-flow.js`** (+ `.d.ts`): Pure model for the 5-step diagram: step definitions, action → step mapping, `reduceFlowState`, and inspector readouts.
- **`public/lib/relay-desk.js`** (+ `.d.ts`): Pure RelayDesk board model: lane projection (`groupTasksByLane`), owner labels, per-card actions, outage scenario, and shared op builders (`relayOps`).
- **`public/lib/relay-board-view.js`, `public/lib/relay-board.css`**: Shared 3-lane board renderer (DOM API only, focus and note drafts preserved across remote re-renders).
- **`public/lib/peer-link.js`**: Minimal two-peer WebRTC link used by `/app` (initiator-only offers, signaling polling stops once `RTCDataChannel` opens, automatic reconnect unless offline).
- **`public/app/index.html`, `public/app/relaydesk.css`, `public/app/relaydesk.js`**: The RelayDesk app on `/app`, with its own `relaydesk_db` IndexedDB store.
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
