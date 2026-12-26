export type TaskState = 'READY' | 'RUNNING' | 'RETRY' | 'SUSPENDED' | 'FAILED' | 'DONE' | 'CANCELED';

export type BulkAction = 'retry' | 'cancel' | 'delete' | 'suspend' | 'resume';

export interface Capabilities {
  flows: boolean;
  feeds: boolean;
  feedAdmin?: boolean;
  schedules: boolean;
  canMutate: boolean;
  /** Whether payloads are shown to this user. */
  seesPayloads: boolean;
}

export interface TopicStats {
  topic: string;
  ready: number;
  running: number;
  retry: number;
  suspended: number;
  failed: number;
  paused: boolean;
}

export interface Overview {
  ready: number;
  running: number;
  retry: number;
  suspended: number;
  failed: number;
  liveNodes: number;
  pausedTopics: number;
  topics: TopicStats[];
}

export interface SnapshotPoint {
  capturedAt: string;
  topic: string;
  ready: number;
  running: number;
  retry: number;
  failed: number;
  oldestReadyAgeMs: number;
}

export type BatchState = 'OPEN' | 'SEALED' | 'COMPLETED' | 'CANCELLED';

/** A fan-in batch (`varde.batches()`): its members' outcomes so far. */
export interface BatchSummary {
  batchId: number;
  name: string;
  state: BatchState;
  total: number;
  pending: number;
  succeeded: number;
  deadLettered: number;
  cancelled: number;
  filtered: number;
  expired: number;
  onCompleteTopic: string | null;
  onCompleteIdentifier: string | null;
  createdAt: string;
  sealedAt: string | null;
  completedAt: string | null;
}

export interface NodeSummary {
  nodeId: string;
  lastSeenAt: string;
  startedAt: string;
  live: boolean;
  /** The topics the node runs: those it has handlers for, less what its include and exclude topics leave out. */
  topics: string[];
}

/** What a running task last said about how far it has come (`Task.reportProgress`). */
export interface TaskProgress {
  percent: number;
  detail: string | null;
  at: string;
}

/** Whether a dead letter's payload decodes with its handler's codec. */
export interface DecodeCheck {
  taskId: number;
  contentType: string;
  decodes: boolean;
  /** Why not; only for users who see payloads. */
  error: string | null;
}

/** Dead letters of a topic grouped by normalized error signature. */
export interface DeadLetterGroup {
  signature: string;
  count: number;
  oldestDeadAt: string;
  newestDeadAt: string;
  sampleTaskId: number;
  sampleIdentifier: string;
  sampleError: string | null;
}

export interface PatchSample {
  taskId: number;
  contentType: string;
  beforeJson: string | null;
  afterJson: string | null;
  error: string | null;
}

export interface PatchPreview {
  inspected: number;
  valid: number;
  invalid: number;
  skippedNonJson: number;
  samples: PatchSample[];
}

export interface ReviveResult {
  revived: number;
  nextRunAt: string;
  skippedTaskIds: number[];
}

export interface TaskSummary {
  id: number;
  topic: string;
  state: TaskState;
  attempt: number;
  priority: number;
  identifier: string | null;
  runAt: string;
  lockedBy: string | null;
  createdAt: string;
  updatedAt: string;
  parentId: number | null;
  rootId: number | null;
  lastError: string | null;
  /** Only for running tasks that reported it. */
  progress?: TaskProgress | null;
}

export interface TaskDetail extends TaskSummary {
  payload: string | null;
  /** How the payload is stored, such as `json`. */
  contentType?: string | null;
  /** The payload is too large to show whole, so it cannot be edited here. */
  payloadTruncated?: boolean;
  headers: string | null;
  completedAt: string | null;
}

/** Structured, compiler-style diagnostic attached to findings and errors. */
export interface DiagnosticLocation {
  kind: 'SOURCE' | 'PROPERTY' | 'DATABASE' | 'RUNTIME';
  label: string;
  detail: string | null;
}

export interface DiagnosticComparison {
  field: string;
  leftLabel: string;
  left: string | null;
  rightLabel: string;
  right: string | null;
}

export interface DiagnosticFix {
  title: string;
  snippet: string | null;
  language: string | null;
}

export interface Diagnostic {
  code: string;
  severity: 'ERROR' | 'WARNING' | 'INFO';
  headline: string;
  location: DiagnosticLocation | null;
  summary: string | null;
  comparisons: DiagnosticComparison[];
  notes: string[];
  fixes: DiagnosticFix[];
  docPath: string | null;
  since: string | null;
}

/** Something that is wrong, or that could not be checked. */
export interface Finding {
  problem: string;
  message: string;
  advice: string;
  topic: string | null;
  taskId: number | null;
  since: string | null;
  diagnostic?: Diagnostic | null;
}

/** What is wrong, as one node sees it. */
export interface Diagnosis {
  at: string;
  node: string;
  findings: Finding[];
}

/** Something that someone did by hand. */
export interface AdminAction {
  id: number;
  at: string;
  /** Such as REVIVE or PAUSE_TOPIC. A newer server may send others. */
  kind: string;
  topic: string | null;
  batchId: number | null;
  who: string | null;
  node: string;
  /** Why, or what was set. */
  detail: string | null;
  /** How many tasks it changed. */
  tasks: number;
  /** The first of them, or only the one that was asked about. */
  taskIds: number[];
  /** What each of `taskIds` was queued again as, if it was. */
  copyIds: number[];
}

/** One reason that the server gives for where a task is, such as that its topic is paused. */
export interface TaskReason {
  cause: string;
  message: string;
  taskId: number | null;
}

export interface AttemptSummary {
  attempt: number;
  nodeId: string;
  failedAt: string;
  outcome: string;
  error: string | null;
  /** The stack trace, of the latest failed attempt only. */
  trace: string | null;
  /** The last lines that it logged, under the same conditions, if the application keeps them. */
  logs: LogLine[];
  /** There are lines, but this user may not see them. */
  logsHidden: boolean;
}

export interface LogLine {
  at: string;
  level: string;
  logger: string;
  message: string;
}

export interface RateLimitEntry {
  topic: string;
  ratePerSec: number;
  burst: number;
  refilledAt: string;
}

/** The concurrency that is set for a topic, instead of the one in the code of the nodes. */
export interface ConcurrencyEntry {
  topic: string;
  perNode: number | null;
  cluster: number | null;
  updatedAt: string;
  updatedBy: string | null;
}

export interface IndexStats {
  indexName: string;
  indexBytes: number;
  /** The share of the index that its entries do not explain, from 0 to 1. */
  estimatedBloat: number;
  valid: boolean;
}

export interface BulkPreview {
  count: number;
  ids: number[];
}

export type FlowAction = 'revive' | 'retry' | 'rerun' | 'cancel' | 'terminate';

export interface FlowWorkflowCounts {
  workflow: string;
  counts: Record<string, number>;
}

export interface FlowRunSummary {
  runId: string;
  flowName: string;
  flowVersion: number;
  revision?: number;
  businessKey?: string | null;
  generation?: number;
  failedActivations?: number;
  cancelRequested?: boolean;
  state:
    | 'RUNNING'
    | 'WAITING'
    | 'COMPLETED'
    | 'FAILED'
    | 'CANCELLED'
    | 'TERMINATED'
    | 'STUCK'
    | 'COMPENSATING'
    | 'COMPENSATION_FAILED'
    | string;
  inputJson: string | null;
  outputJson: string | null;
  error: string | null;
  parentRunId: string | null;
  rootRunId: string;
  createdAt: string;
  updatedAt: string;
  completedAt: string | null;
}

export interface FlowEvent {
  /** Its place in the journal. */
  seq: number;
  /** The step's path, which `resetToStep` takes. */
  stepPath: string;
  /** The branch it is in, such as `items[3]`; empty for the main one. */
  branchPath: string;
  kind: string;
  status: string;
  stepName: string;
  durationMs?: number;
  payloadJson: string | null;
  createdAt: string;
  /** The line of code that made the step, in a workflow that is a plain method. */
  source?: string | null;
}

export interface FlowSignal {
  id: number;
  name: string;
  dedupKey?: string | null;
  payloadJson: string | null;
  receivedAt: string;
  consumedAt: string | null;
  consumedStepPath?: string | null;
}

/** Why the code of the server's node does not fit a run, from `WorkflowAdmin.replay`. */
export interface FlowReplayProblem {
  kind: 'UNREADABLE' | 'OUT_OF_ORDER' | 'UNKNOWN_STEP' | 'CODE_CHANGED' | string;
  /** Empty if the problem is not with one step. */
  stepPath: string;
  message: string;
}

/** The run gone through with the code of the server's node, without executing a step. */
export interface FlowReplay {
  /** Where the run goes on: one step for each branch with steps to do. Empty if it has done them all. */
  resumesAt: string[];
  /** What each `patched(...)` step chose: true for the new steps. */
  patches: Record<string, boolean>;
  problems: FlowReplayProblem[];
}

export interface FlowRunDetail {
  run: FlowRunSummary;
  events: FlowEvent[];
  state: Record<string, string>;
  signals: FlowSignal[];
  children: FlowRunSummary[];
  /** The signals the workflow's steps wait for, by name. */
  signalNames: string[];
  /** Null if the server's node does not have the workflow. */
  replay: FlowReplay | null;
}

export type FlowSignalDelivery = 'DELIVERED' | 'DUPLICATE' | 'NOT_FOUND' | 'RUN_FINISHED';

export interface FlowSignalRequest {
  name: string;
  /** The payload as JSON; empty for none. */
  payloadJson: string;
  dedupKey?: string;
}

export interface FlowSnapshot {
  fileName: string;
  snapshot: string;
}

export interface ReproExport {
  fileName: string;
  redactionProfile: string;
  redactedPaths: string[];
  bundleJson: string;
}

export interface FlowTimeTravelRequest {
  inPlace?: boolean;
  newBusinessKey?: string;
  rewindToStep?: string;
  stepOverrides?: Record<string, { contentType: string; text?: string }>;
  includeOpenSignals?: boolean;
  expectedRevision?: number;
  compensationPolicy?: 'REJECT' | 'REEXECUTE_UNDONE';
  reason?: string;
}

export interface FlowForkPreview {
  sourceRunId: string;
  sourceRevision: number;
  workflowName: string;
  sourceBusinessKey: string;
  keptSteps: string[];
  droppedSteps: string[];
  patchedSteps: string[];
  warnings: string[];
  replayProblems: { kind: string; stepPath: string; message: string }[];
  valid: boolean;
}

export interface FlowForkResult {
  runId: string;
  businessKey: string;
  sourceRunId: string;
  sourceRevision: number;
  keptSteps: string[];
  patchedSteps: string[];
}

export interface FlowPatchResult {
  runId: string;
  newRevision: number;
  keptSteps: string[];
  patchedSteps: string[];
}

export interface FeedSummary {
  name: string;
  paused: boolean;
  partitionCount: number;
  activeLeases: number;
  errorCount: number;
  totalProcessed: number;
  lastUpdatedAt: string | null;
}

export interface FeedPartition {
  feedName: string;
  partitionKey: string;
  cursor: string;
  paused: boolean;
  consecutiveErrors: number;
  lastError: string | null;
  nextPollAt: string | null;
  itemsProcessed: number;
  updatedAt: string | null;
}

export interface FeedReplay {
  id: string;
  feedName: string;
  partitionKey: string;
  fromCursor: string;
  toCursor: string | null;
  state: string;
  itemsReplayed: number;
  createdAt: string;
  completedAt: string | null;
}

export interface FeedPeekPage {
  feed: string;
  partition: string;
  cursor: string;
  entries: unknown[];
  nextCursor: string;
  more: boolean;
}

export interface FeedHistoryEntry {
  id: number;
  feedName: string;
  partitionKey: string;
  cursor: string;
  recordedAt: string;
}

export interface FeedDetail {
  name: string;
  paused: boolean;
  partitions: FeedPartition[];
  replays: FeedReplay[];
  history: FeedHistoryEntry[];
}

export interface ScheduleSummary {
  name: string;
  topic: string;
  cron: string;
  timezone: string;
  paused: boolean;
  nextRunAt: string | null;
  lastRunAt: string | null;
  updatedAt: string | null;
}
