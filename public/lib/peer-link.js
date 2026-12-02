/**
 * PeerLink: minimal two-peer WebRTC link for RelayDesk (/app).
 * - Signaling: short-lived SDP/ICE rows on the SwarmSignaling Durable Object
 *   (/api/room/:id/signal[s]); polling stops once the RTCDataChannel opens.
 * - Only the initiator sends offers, so offer glare cannot happen.
 * - Reconnects automatically after the channel closes, unless stop() was called
 *   (the "Wi-Fi Offline" toggle).
 */
import { summarizeIceStats } from "./ice-stats.js";

const FIRST_POLL_MS = 350;
const RETRY_POLL_MS = 1000;
const CONNECT_TIMEOUT_MS = 9000;
const RECONNECT_DELAY_MS = 500;

/**
 * @typedef {"offline" | "connecting" | "open"} PeerLinkState
 */

/**
 * @typedef {Object} PeerLinkOptions
 * @property {string} roomId
 * @property {string} localPeerId
 * @property {string} remotePeerId
 * @property {boolean} initiator
 * @property {RTCIceServer[]} [iceServers]
 * @property {string} [channelLabel]
 * @property {(frame: Record<string, any>) => void} onFrame
 * @property {(state: PeerLinkState) => void} [onState]
 * @property {(message: string) => void} [onLog]
 */

export class PeerLink {
  /** @param {PeerLinkOptions} options */
  constructor(options) {
    this.options = options;
    /** @type {PeerLinkState} */
    this.state = "offline";
    /** @type {RTCPeerConnection | null} */
    this.pc = null;
    /** @type {RTCDataChannel | null} */
    this.channel = null;
    this.epoch = 0;
    this.afterSeq = 0;
    this.wantOnline = false;
    this.attempt = 0;
    /** @type {RTCIceCandidateInit[]} */
    this.pendingCandidates = [];
    /** @type {ReturnType<typeof setInterval> | null} */
    this.pollTimer = null;
    /** @type {ReturnType<typeof setTimeout> | null} */
    this.watchdog = null;
    /** @type {ReturnType<typeof setTimeout> | null} */
    this.reconnectTimer = null;
    this.polling = false;
    this.stats = { doCalls: 0, tx: 0, rx: 0, connects: 0 };
  }

  /** @param {string} message */
  log(message) {
    if (this.options.onLog) this.options.onLog(message);
  }

  /** @param {PeerLinkState} next */
  setState(next) {
    if (this.state === next) return;
    this.state = next;
    if (this.options.onState) this.options.onState(next);
  }

  get isOpen() {
    return Boolean(this.channel && this.channel.readyState === "open");
  }

  start() {
    this.wantOnline = true;
    this.attempt = 0;
    void this.connect();
  }

  stop() {
    this.wantOnline = false;
    this.teardown();
    this.setState("offline");
  }

  /**
   * @param {Record<string, unknown>} frame
   * @returns {boolean}
   */
  send(frame) {
    if (!this.channel || this.channel.readyState !== "open") return false;
    this.channel.send(JSON.stringify(frame));
    this.stats.tx += 1;
    return true;
  }

  async iceSummary() {
    const pc = this.pc;
    if (!pc) return summarizeIceStats(null);
    try {
      const report = await pc.getStats();
      return summarizeIceStats(
        /** @type {Iterable<Record<string, unknown>>} */ (/** @type {unknown} */ (report.values()))
      );
    } catch {
      return summarizeIceStats(null);
    }
  }

  teardown() {
    this.epoch += 1;
    this.stopPolling();
    if (this.watchdog !== null) {
      clearTimeout(this.watchdog);
      this.watchdog = null;
    }
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.channel) {
      try {
        this.channel.close();
      } catch {
        // already closed
      }
      this.channel = null;
    }
    if (this.pc) {
      try {
        this.pc.close();
      } catch {
        // already closed
      }
      this.pc = null;
    }
    this.pendingCandidates = [];
  }

  scheduleReconnect() {
    if (!this.wantOnline || this.reconnectTimer !== null) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.wantOnline) void this.connect();
    }, RECONNECT_DELAY_MS);
  }

  apiBase() {
    return `/api/room/${encodeURIComponent(this.options.roomId)}`;
  }

  /** @param {Record<string, unknown>} body */
  async postSignal(body) {
    this.stats.doCalls += 1;
    const res = await fetch(`${this.apiBase()}/signal`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        fromPeer: this.options.localPeerId,
        toPeer: this.options.remotePeerId,
        ...body,
      }),
    });
    if (!res.ok) {
      throw new Error(`signal POST failed (${res.status})`);
    }
  }

  async connect() {
    this.teardown();
    const epoch = this.epoch;
    this.attempt += 1;
    this.setState("connecting");

    if (this.options.initiator) {
      // Clear stale offers/answers from earlier sessions in this room.
      try {
        this.stats.doCalls += 1;
        await fetch(`${this.apiBase()}/signals`, { method: "DELETE" });
      } catch {
        // signaling still works without the cleanup
      }
      if (epoch !== this.epoch) return;
    }

    this.pc = this.buildPeerConnection(epoch);
    this.startPolling(epoch);
    this.watchdog = setTimeout(() => {
      this.watchdog = null;
      if (epoch !== this.epoch || this.isOpen || !this.wantOnline) return;
      this.log(`No channel after ${CONNECT_TIMEOUT_MS / 1000}s; retrying handshake`);
      void this.connect();
    }, CONNECT_TIMEOUT_MS);
  }

  /**
   * @param {number} epoch
   * @returns {RTCPeerConnection}
   */
  buildPeerConnection(epoch) {
    const pc = new RTCPeerConnection({
      iceServers: this.options.iceServers ?? [{ urls: "stun:stun.cloudflare.com:3478" }],
    });

    pc.onicecandidate = ({ candidate }) => {
      if (!candidate || epoch !== this.epoch || pc !== this.pc) return;
      void this.postSignal({
        type: "candidate",
        candidate: {
          candidate: candidate.candidate,
          sdpMid: candidate.sdpMid,
          sdpMLineIndex: candidate.sdpMLineIndex,
          usernameFragment: candidate.usernameFragment,
        },
      }).catch(() => {});
    };

    pc.onconnectionstatechange = () => {
      if (epoch !== this.epoch || pc !== this.pc) return;
      if (pc.connectionState === "failed") {
        this.log("Peer connection failed; reconnecting");
        this.setState(this.wantOnline ? "connecting" : "offline");
        this.scheduleReconnect();
      }
    };

    if (this.options.initiator) {
      pc.onnegotiationneeded = async () => {
        if (epoch !== this.epoch || pc !== this.pc) return;
        try {
          await pc.setLocalDescription();
          if (epoch !== this.epoch || !pc.localDescription) return;
          await this.postSignal({
            type: "offer",
            sdp: { type: pc.localDescription.type, sdp: pc.localDescription.sdp },
          });
          this.log("Posted SDP offer to SwarmSignaling");
        } catch (err) {
          this.log(`Offer failed: ${err instanceof Error ? err.message : String(err)}`);
        }
      };
      const channel = pc.createDataChannel(this.options.channelLabel || "relaydesk", { ordered: true });
      this.attachChannel(channel, epoch);
    } else {
      pc.ondatachannel = (event) => {
        if (epoch !== this.epoch || pc !== this.pc) return;
        this.attachChannel(event.channel, epoch);
      };
    }
    return pc;
  }

  /**
   * @param {RTCDataChannel} channel
   * @param {number} epoch
   */
  attachChannel(channel, epoch) {
    this.channel = channel;
    channel.onopen = () => {
      if (epoch !== this.epoch || channel !== this.channel) return;
      this.stopPolling();
      if (this.watchdog !== null) {
        clearTimeout(this.watchdog);
        this.watchdog = null;
      }
      this.attempt = 0;
      this.stats.connects += 1;
      this.log("RTCDataChannel open; signaling polling stopped");
      this.setState("open");
    };
    channel.onclose = () => {
      if (epoch !== this.epoch || channel !== this.channel) return;
      this.log("RTCDataChannel closed");
      this.setState(this.wantOnline ? "connecting" : "offline");
      this.scheduleReconnect();
    };
    channel.onmessage = (event) => {
      if (epoch !== this.epoch || channel !== this.channel) return;
      /** @type {unknown} */
      let frame;
      try {
        frame = JSON.parse(String(event.data));
      } catch {
        return;
      }
      if (!frame || typeof frame !== "object" || Array.isArray(frame)) return;
      this.stats.rx += 1;
      this.options.onFrame(/** @type {Record<string, any>} */ (frame));
    };
  }

  stopPolling() {
    if (this.pollTimer !== null) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
  }

  /** @param {number} epoch */
  startPolling(epoch) {
    this.stopPolling();
    const interval = this.attempt <= 1 ? FIRST_POLL_MS : RETRY_POLL_MS;
    void this.pollOnce(epoch);
    this.pollTimer = setInterval(() => {
      if (epoch !== this.epoch) {
        this.stopPolling();
        return;
      }
      void this.pollOnce(epoch);
    }, interval);
  }

  /** @param {number} epoch */
  async pollOnce(epoch) {
    if (this.polling || epoch !== this.epoch || this.isOpen) return;
    this.polling = true;
    try {
      this.stats.doCalls += 1;
      const res = await fetch(
        `${this.apiBase()}/signals?forPeer=${encodeURIComponent(this.options.localPeerId)}&afterSeq=${this.afterSeq}`,
        { cache: "no-store" }
      );
      if (!res.ok) throw new Error(`signals GET failed (${res.status})`);
      const data = await res.json();
      if (epoch !== this.epoch) return;
      if (Array.isArray(data.signals)) {
        for (const record of data.signals) {
          if (typeof record.seq === "number" && record.seq > this.afterSeq) {
            this.afterSeq = record.seq;
          }
          if (epoch !== this.epoch) return;
          await this.handleSignal(record.body, epoch);
        }
      }
    } catch (err) {
      this.log(`Signaling poll error: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      this.polling = false;
    }
  }

  /**
   * @param {any} body
   * @param {number} epoch
   */
  async handleSignal(body, epoch) {
    if (!body || typeof body !== "object") return;
    let pc = this.pc;
    if (!pc || epoch !== this.epoch) return;

    if (body.type === "offer" && !this.options.initiator && body.sdp) {
      // A fresh offer always starts a fresh session on the responder side.
      if (pc.remoteDescription || pc.signalingState !== "stable") {
        try {
          pc.close();
        } catch {
          // ignore
        }
        // Keep queued candidates: the new offer's candidates can arrive before the offer.
        this.channel = null;
        pc = this.buildPeerConnection(epoch);
        this.pc = pc;
      }
      try {
        await pc.setRemoteDescription(body.sdp);
        await this.drainCandidates(pc);
        await pc.setLocalDescription();
        if (epoch !== this.epoch || !pc.localDescription) return;
        await this.postSignal({
          type: "answer",
          sdp: { type: pc.localDescription.type, sdp: pc.localDescription.sdp },
        });
        this.log("Posted SDP answer to SwarmSignaling");
      } catch (err) {
        this.log(`Answer failed: ${err instanceof Error ? err.message : String(err)}`);
      }
      return;
    }

    if (body.type === "answer" && this.options.initiator && body.sdp) {
      if (pc.signalingState !== "have-local-offer") return;
      try {
        await pc.setRemoteDescription(body.sdp);
        await this.drainCandidates(pc);
      } catch (err) {
        this.log(`Ignoring stale answer: ${err instanceof Error ? err.message : String(err)}`);
      }
      return;
    }

    if (body.type === "candidate" && body.candidate) {
      if (!pc.remoteDescription) {
        this.pendingCandidates.push(body.candidate);
        return;
      }
      try {
        await pc.addIceCandidate(body.candidate);
      } catch {
        // candidate from an earlier session; safe to drop
      }
    }
  }

  /** @param {RTCPeerConnection} pc */
  async drainCandidates(pc) {
    const queued = this.pendingCandidates.splice(0);
    for (const candidate of queued) {
      try {
        await pc.addIceCandidate(candidate);
      } catch {
        // candidate from an earlier session; safe to drop
      }
    }
  }
}
