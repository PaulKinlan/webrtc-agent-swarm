export type FlowStepId = "handshake" | "p2p" | "enqueue" | "claim" | "merge";

export type FlowAction =
  | "connect"
  | "disconnect"
  | "enqueue"
  | "claim"
  | "note"
  | "complete"
  | "delete"
  | "offline-conflict"
  | "delta-sync"
  | "guard-422";

export type FlowPhase = "start" | "pass" | "warn" | "reset";

export interface FlowStep {
  id: FlowStepId;
  number: number;
  title: string;
  tech: string;
  summary: string;
}

export interface FlowStepState {
  status: "idle" | "pass" | "warn";
  active: boolean;
}

export interface FlowState {
  steps: Record<FlowStepId, FlowStepState>;
  lastAction: FlowAction | null;
  focusStep: FlowStepId | null;
}

export interface FlowReadoutRow {
  label: string;
  value: string;
}

export interface FlowSnapshot {
  signalingState: string;
  doHttpCalls: number;
  guardStatus: string;
  sqliteTables: string[];
  serverTaskRows: number;
  channelState: string;
  icePair: string;
  txFrames: number;
  rxFrames: number;
  opsCount: number;
  clock: number;
  queuedCount: number;
  claimedCount: number;
  doneCount: number;
  idbRecords: string;
  localDigest: string;
  remoteDigest: string;
  digestsMatch: boolean;
  vectorClock: string;
  deltaSummary: string;
  tombstones: number;
  drillStatus: string;
}

export const FLOW_STEPS: ReadonlyArray<FlowStep>;
export const FLOW_STEP_IDS: ReadonlyArray<FlowStepId>;
export const FLOW_ACTION_STEPS: Readonly<Record<FlowAction, ReadonlyArray<FlowStepId>>>;
export function flowActionForOp(op: string): FlowAction | null;
export function createFlowState(): FlowState;
export function reduceFlowState(
  prev: FlowState | null | undefined,
  action: FlowAction,
  phase: FlowPhase,
  onlySteps?: ReadonlyArray<FlowStepId>
): FlowState;
export function flowStepClasses(stepState: FlowStepState | null | undefined): string[];
export function flowStepStatusLabel(stepState: FlowStepState | null | undefined): string;
export function buildStepReadout(stepId: FlowStepId, snapshot: Partial<FlowSnapshot>): FlowReadoutRow[];
export function getFlowStep(stepId: string): FlowStep | null;
