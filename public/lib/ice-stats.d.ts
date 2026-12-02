export type IceCandidateType = "host" | "srflx" | "prflx" | "relay" | "unknown";
export type IceTransportProtocol = "udp" | "tcp" | "unknown";

export interface GatheredCandidateCounts {
  host: number;
  srflx: number;
  prflx: number;
  relay: number;
}

export interface IceTelemetrySummary {
  hasActivePair: boolean;
  localCandidateType: IceCandidateType;
  remoteCandidateType: IceCandidateType;
  protocol: IceTransportProtocol;
  rttMs: number | null;
  bytesSent: number;
  bytesReceived: number;
  usesRelay: boolean;
  directP2p: boolean;
  gatheredLocalTypes: GatheredCandidateCounts;
  summary: string;
}

export function summarizeIceStats(
  statsInput:
    | Iterable<Record<string, unknown>>
    | { values(): Iterable<Record<string, unknown>> }
    | null
    | undefined
): IceTelemetrySummary;
