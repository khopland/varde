export type TaskState = 'READY' | 'RUNNING' | 'RETRY' | 'FAILED' | 'DONE' | 'CANCELED';

export type BulkAction = 'retry' | 'cancel' | 'delete';

export interface TopicFamilyKey {
  key: string;
  active: boolean;
  updatedAt: string;
}

export interface TopicFamily {
  name: string;
  activeKeys: string[];
  keys: TopicFamilyKey[];
}

export interface Capabilities {
  flows: boolean;
  flowAdmin?: boolean;
  feeds: boolean;
  schedules: boolean;
  batches: boolean;
  canMutate: boolean;
}

export interface TopicStats {
  topic: string;
  ready: number;
  running: number;
  retry: number;
  failed: number;
  done: number;
  canceled: number;
  paused: boolean;
  oldestReadyAt: string | null;
}

export interface Overview {
  ready: number;
  running: number;
  retry: number;
  failed: number;
  done: number;
  canceled: number;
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
  done: number;
  oldestReadyAgeMs: number;
}

export interface NodeSummary {
  nodeId: string;
  lastSeenAt: string;
  startedAt: string;
  maxInflight: number;
  inflight: number;
  live: boolean;
}

export interface TaskSummary {
  id: number;
  topic: string;
  state: TaskState;
  attempt: number;
  maxAttempts: number;
  priority: number;
  dedupKey: string | null;
  runAt: string;
  lockedBy: string | null;
  createdAt: string;
  updatedAt: string;
  parentId: number | null;
  rootId: number | null;
  lastError: string | null;
  progress: number | null;
  progressMessage: string | null;
}

export interface TaskDetail extends TaskSummary {
  payload: string | null;
  headers: string | null;
  batchId: number | null;
  checkpoints: Record<string, string>;
}

export interface AttemptSummary {
  attempt: number;
  nodeId: string;
  startedAt: string;
  finishedAt: string | null;
  outcome: string;
  error: string | null;
}

export interface RateLimitEntry {
  topic: string;
  ratePerSec: number;
  burst: number;
  tokens: number;
  refilledAt: string;
}

export interface IndexStats {
  indexName: string;
  tableName: string;
  indexBytes: number;
  tableBytes: number;
  valid: boolean;
}

export interface BulkPreview {
  count: number;
  ids: number[];
}

export interface BatchSummary {
  id: number;
  callbackTopic: string;
  callbackPayload: string;
  callbackTaskId: number | null;
  total: number;
  completed: number;
  failed: number;
  state: 'OPEN' | 'COMPLETED' | 'FAILED' | string;
  createdAt: string;
  completedAt: string | null;
}

export interface BatchDetail {
  batch: BatchSummary;
  children: TaskSummary[];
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
  wakeAt: string | null;
  waitingSignal: string | null;
  parentRunId: string | null;
  rootRunId: string;
  createdAt: string;
  updatedAt: string;
  completedAt: string | null;
}

export interface FlowEvent {
  generation: number;
  branchPath: string;
  seq: number;
  kind: string;
  status: string;
  stepName: string | null;
  attempt?: number;
  durationMs?: number | null;
  payloadJson: string | null;
  errorJson?: string | null;
  taskId: number | null;
  childRunId: string | null;
  createdAt: string;
}

export interface FlowSignal {
  id: number;
  name: string;
  dedupKey?: string | null;
  payloadJson: string | null;
  receivedAt: string;
  consumedAt: string | null;
  consumedSeq?: number | null;
}

export interface FlowRunDetail {
  run: FlowRunSummary;
  events: FlowEvent[];
  state: Record<string, string>;
  signals: FlowSignal[];
  children: FlowRunSummary[];
}

export interface FeedSummary {
  name: string;
  paused: boolean;
  partitionCount: number;
  activeLeases: number;
  errorCount: number;
  totalProcessed: number;
  pendingReplays: number;
  lastUpdatedAt: string | null;
}

export interface FeedPartition {
  feedName: string;
  partitionKey: string;
  cursor: string;
  ownerNode: string | null;
  leaseUntil: string | null;
  leaseActive: boolean;
  consecutiveErrors: number;
  lastError: string | null;
  nextPollAt: string | null;
  itemsProcessed: number;
  updatedAt: string | null;
}

export interface FeedReplay {
  id: number;
  feedName: string;
  partitionKey: string;
  fromCursor: string;
  toCursor: string | null;
  state: string;
  itemsReplayed: number;
  error: string | null;
  createdAt: string;
  completedAt: string | null;
}

export interface FeedHistoryEntry {
  id: number;
  feedName: string;
  partitionKey: string;
  cursor: string;
  itemsCount: number;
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
  payload: string | null;
  paused: boolean;
  nextRunAt: string | null;
  lastRunAt: string | null;
  lastTaskId: number | null;
  createdAt: string | null;
  updatedAt: string | null;
}
