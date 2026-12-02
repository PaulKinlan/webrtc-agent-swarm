import type { CrdtState, CrdtTaskView } from "./crdt-log.d.ts";

export type RelayLaneId = "queued" | "claimed" | "done";
export type RelayRole = "triage" | "researcher" | "executor" | "verifier";

export interface RelayLane {
  id: RelayLaneId;
  title: string;
  empty: string;
}

export interface RelayBoard {
  queued: CrdtTaskView[];
  claimed: CrdtTaskView[];
  done: CrdtTaskView[];
  tombstones: number;
}

export interface RelayCardActions {
  claim: boolean;
  note: boolean;
  complete: boolean;
  remove: boolean;
}

export interface RelayOpInput {
  op: string;
  payload: Record<string, unknown>;
}

export const RELAY_LANES: ReadonlyArray<RelayLane>;
export const RELAY_ROLES: ReadonlyArray<RelayRole>;
export const OUTAGE_SCENARIO: ReadonlyArray<{ title: string; role: RelayRole }>;
export const PEER_LABELS: Readonly<Record<string, string>>;
export const PEER_SHORT_LABELS: Readonly<Record<string, string>>;
export function peerLabel(peerId: string | null | undefined): string;
export function peerShortLabel(peerId: string | null | undefined): string;
export function laneForTask(
  task: Pick<CrdtTaskView, "status" | "removed"> | null | undefined
): RelayLaneId | null;
export function ownerLabel(task: Pick<CrdtTaskView, "assignee" | "status"> | null | undefined): string;
export function groupTasksByLane(state: CrdtState | null | undefined): RelayBoard;
export function laneCounts(board: RelayBoard): {
  queued: number;
  claimed: number;
  done: number;
  tombstones: number;
};
export function cardActions(
  task: Pick<CrdtTaskView, "status" | "assignee" | "removed">,
  localPeerId: string
): RelayCardActions;
export function normalizeRole(raw: unknown): RelayRole;
export function cleanText(raw: unknown, maxLength?: number): string | null;
export const relayOps: Readonly<{
  enqueue(taskId: string, title: string, role: RelayRole): RelayOpInput;
  claim(taskId: string, peerId: string): RelayOpInput;
  note(taskId: string, note: string): RelayOpInput;
  complete(taskId: string, assignee: string | null): RelayOpInput;
  remove(taskId: string): RelayOpInput;
}>;
export function makeTaskId(prefix?: string, randomFn?: () => string): string;
