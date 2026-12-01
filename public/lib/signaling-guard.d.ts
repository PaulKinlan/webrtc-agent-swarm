export interface SanitizedSdp {
  type: "offer" | "answer";
  sdp: string;
}

export interface SanitizedIceCandidate {
  candidate: string;
  sdpMid: string | null;
  sdpMLineIndex: number | null;
  usernameFragment: string | null;
}

export type SanitizedSignalBody =
  | { type: "offer" | "answer"; sdp: SanitizedSdp }
  | { type: "candidate"; candidate: SanitizedIceCandidate | null }
  | { type: "bye"; reason: string };

export interface ValidatedSignal {
  fromPeer: string;
  toPeer: string;
  kind: "offer" | "answer" | "candidate" | "bye";
  body: SanitizedSignalBody;
}

export type SignalValidationResult =
  | { ok: true; signal: ValidatedSignal }
  | { ok: false; status: number; error: string };

export function validatePeerId(
  rawPeerId: unknown
): { ok: true; peerId: string } | { ok: false; error: string };

export function validateSignalEnvelope(rawBody: unknown): SignalValidationResult;
