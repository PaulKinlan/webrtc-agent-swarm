export interface CrdtOperationInput {
  id?: string;
  peerId: string;
  lamport?: number;
  op: string;
  payload?: Record<string, unknown> | unknown;
}

export interface CrdtOperation {
  id: string;
  peerId: string;
  lamport: number;
  op: string;
  payload: Record<string, unknown>;
}

export interface CrdtStamp {
  lamport: number;
  peerId: string;
  id: string;
}

export interface CrdtNote {
  id: string;
  peerId: string;
  lamport: number;
  text: string;
}

export interface CrdtTaskView {
  taskId: string;
  title: string;
  role: string;
  status: string;
  assignee: string | null;
  notes: CrdtNote[];
  removed: boolean;
  lamport: number;
  updatedBy: string;
  lastOpId: string;
  addStamp: CrdtStamp | null;
  removeStamp: CrdtStamp | null;
}

export interface CrdtState {
  version: 1;
  clock: number;
  ops: CrdtOperation[];
  tasks: Record<string, CrdtTaskView>;
}

export interface CrdtDeltaResult {
  ops: CrdtOperation[];
  fullOpsCount: number;
  deltaOpsCount: number;
  fullBytes: number;
  deltaBytes: number;
  savedBytes: number;
}

export type RoomValidationResult =
  | { ok: true; roomId: string }
  | { ok: false; error: string };

export function compareStrings(a: string, b: string): number;
export function canonicalizeValue(value: unknown): unknown;
export function compareOperations(a: CrdtOperation, b: CrdtOperation): number;
export function createCrdtState(): CrdtState;
export function appendOperation(
  state: CrdtState | null | undefined,
  opInput: CrdtOperationInput
): CrdtState;
export function mergeCrdtStates(
  stateA: CrdtState | null | undefined,
  stateB: CrdtState | null | undefined
): CrdtState;
export function listActiveTasks(state: CrdtState | null | undefined): CrdtTaskView[];
export function computeLogDigest(state: CrdtState | null | undefined): string;
export function computeVectorClock(state: CrdtState | null | undefined): Record<string, number>;
export function computeDeltaOps(
  localState: CrdtState | null | undefined,
  remoteVectorClock: Record<string, number> | null | undefined
): CrdtDeltaResult;
export function validateRoomId(rawRoomId: unknown): RoomValidationResult;
