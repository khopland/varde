import * as fixtures from './fixtures';
import type { ApiClient } from './http-client';
import { ApiError, resolveBulkTarget } from './shared';

function found<T>(value: T | null, what: string): T {
  if (!value) throw new ApiError(404, `${what} not found`);
  return value;
}

const affected = (changed: boolean) => ({ affected: changed ? 1 : 0 });

/** The dashboard's API over in-memory demo data, for `npm run dev:fixtures`. */
export const fixturesClient: ApiClient = {
  capabilities: async () => fixtures.fixtureCapabilities,
  overview: async () => fixtures.getFixtureOverview(),
  snapshots: async () => fixtures.getFixtureSnapshots(),
  nodes: async () => fixtures.getFixtureNodes(),
  batches: async (runningOnly = false) =>
    fixtures.getFixtureBatches().filter((b) => !runningOnly || b.state === 'OPEN' || b.state === 'SEALED'),
  batch: async (batchId) => found(fixtures.getFixtureBatches().find((b) => b.batchId === batchId) ?? null, 'batch'),
  cancelBatch: async (batchId) => ({ cancelled: fixtures.cancelFixtureBatch(batchId) }),
  diagnosis: async () => fixtures.getFixtureDiagnosis(),
  history: async (params) => fixtures.getFixtureHistory(params),
  indexStats: async () => fixtures.getFixtureIndexStats(),

  tasks: async (params) => fixtures.getFixtureTasks(params),
  taskDetail: async (id) => found(fixtures.getFixtureTaskDetail(id), 'task'),
  taskReasons: async (id) => fixtures.getFixtureReasons(id),
  taskAttempts: async (id) => fixtures.getFixtureAttempts(id),
  taskRepro: async (id) => ({
    fileName: `task-${id}.varde-repro.json`,
    redactionProfile: 'default',
    redactedPaths: [],
    bundleJson: JSON.stringify({ format: 'varde-repro', version: 1, kind: 'task', taskId: id }, null, 2),
  }),
  taskTree: async (id) => fixtures.getFixtureTree(id),
  retryTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'READY')),
  discardTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'CANCELED')),
  reviveWithPayload: async (id) => {
    if (!fixtures.mutateFixtureTaskState(id, 'READY')) throw new ApiError(404, 'not_found');
    return { taskId: id };
  },
  decodeCheck: async (topic) => fixtures.getFixtureDecodeChecks(topic),
  deadLetterGroups: async () => [],
  previewDeadLetterPatch: async () => ({ inspected: 0, valid: 0, invalid: 0, skippedNonJson: 0, samples: [] }),
  reviveDeadLettersWithPatch: async () => ({ revived: 0, nextRunAt: new Date().toISOString(), skippedTaskIds: [] }),
  cancelTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'CANCELED')),
  runNowTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'READY')),
  suspendTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'SUSPENDED')),
  resumeTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'READY')),

  pauseTopic: async (topic) => {
    fixtures.mutateFixtureTopicPause(topic, true);
    return { ok: true };
  },
  resumeTopic: async (topic) => {
    fixtures.mutateFixtureTopicPause(topic, false);
    return { ok: true };
  },
  deleteTopic: async () => ({ deleted: true, outcomes: 0 }),
  rateLimits: async () => fixtures.getFixtureRateLimits(),
  setRateLimit: async () => ({ ok: true }),
  clearRateLimit: async () => ({ ok: true }),
  concurrencies: async () => fixtures.getFixtureConcurrencies(),
  setConcurrency: async (topic, perNode, cluster) => {
    fixtures.setFixtureConcurrency(topic, perNode ?? null, cluster ?? null);
    return { ok: true };
  },
  clearConcurrency: async (topic) => {
    fixtures.setFixtureConcurrency(topic, null, null);
    return { ok: true };
  },

  bulkPreview: async (action, params) => {
    if (!resolveBulkTarget(action, params.state) || !params.topic) return { count: 0, ids: [] };
    return fixtures.previewFixtureBulk(action, params);
  },
  bulkAction: async (action, params) => {
    if (!resolveBulkTarget(action, params.state)) {
      throw new ApiError(400, `Bulk ${action} is not supported for state ${params.state}`);
    }
    return { affected: fixtures.previewFixtureBulk(action, params).count };
  },

  flowCounts: async () => fixtures.getFixtureFlowCounts(),
  flows: async (params) => fixtures.getFixtureFlowRuns(params),
  flowDetail: async (runId) => found(fixtures.getFixtureFlowDetail(runId), 'flow run'),
  flowAction: async (runId, action, reason) => ({ updated: fixtures.mutateFixtureFlowAction(runId, action, reason) }),
  flowResetToStep: async (runId, stepPath) => ({ updated: fixtures.resetFixtureFlowToStep(runId, stepPath) }),
  flowSignal: async (runId, signal) => {
    try {
      return { delivery: fixtures.signalFixtureFlow(runId, signal) };
    } catch (e) {
      throw new ApiError(400, e instanceof Error ? e.message : 'bad signal');
    }
  },
  flowSnapshot: async (runId) => found(fixtures.getFixtureFlowSnapshot(runId), 'flow run'),
  flowRepro: async (runId) => ({
    fileName: `flow-${runId.slice(0, 8)}.varde-repro.json`,
    redactionProfile: 'default',
    redactedPaths: [],
    bundleJson: JSON.stringify({ format: 'varde-repro', version: 1, kind: 'workflow', runId }, null, 2),
  }),
  flowForkPreview: async (runId, req) => ({
    sourceRunId: runId,
    sourceRevision: req.expectedRevision ?? 1,
    workflowName: 'demo-flow',
    sourceBusinessKey: 'demo-key',
    keptSteps: req.rewindToStep ? [req.rewindToStep] : [],
    droppedSteps: [],
    patchedSteps: Object.keys(req.stepOverrides ?? {}),
    warnings: [],
    replayProblems: [],
    valid: true,
  }),
  flowFork: async (runId, req) => ({
    runId: `${runId.slice(0, 24)}fork00000001`,
    businessKey: req.newBusinessKey || `fork-${runId.slice(0, 8)}`,
    sourceRunId: runId,
    sourceRevision: req.expectedRevision ?? 1,
    keptSteps: [],
    patchedSteps: Object.keys(req.stepOverrides ?? {}),
  }),
  flowPatchResume: async (runId, req) => ({
    runId,
    newRevision: (req.expectedRevision ?? 1) + 1,
    keptSteps: [],
    patchedSteps: Object.keys(req.stepOverrides ?? {}),
  }),

  feeds: async () => fixtures.getFixtureFeeds(),
  feedDetail: async (name) => found(fixtures.getFixtureFeedDetail(name), 'feed'),
  pauseFeed: async (name) => {
    fixtures.mutateFixtureFeedPause(name, true);
    return { ok: true };
  },
  resumeFeed: async (name) => {
    fixtures.mutateFixtureFeedPause(name, false);
    return { ok: true };
  },
  pauseFeedPartition: async (name, partition) => {
    fixtures.mutateFixtureFeedPartitionPause(name, partition, true);
    return { ok: true };
  },
  resumeFeedPartition: async (name, partition) => {
    fixtures.mutateFixtureFeedPartitionPause(name, partition, false);
    return { ok: true };
  },
  pollFeedNow: async () => ({ triggered: true }),
  resetFeed: async () => ({ reset: true }),
  completeFeed: async () => ({ completed: true }),
  skipFailingFeed: async (_name, count = 1) => ({ skipped: count }),
  clearFeedDedup: async () => ({ cleared: 0 }),
  seekFeedPartition: async (name, partition, target) => {
    fixtures.mutateFixtureFeedSeek(name, partition, target);
    return { sought: true };
  },
  startFeedReplay: async (name, params) => ({ replayId: fixtures.mutateFixtureFeedReplayStart(name, params) }),
  cancelFeedReplay: async (name, replayId) => ({ cancelled: fixtures.mutateFixtureFeedReplayCancel(name, replayId) }),
  peekFeedPartition: async (name, partition, params = {}) => fixtures.getFixtureFeedPeek(name, partition, params),

  schedules: async () => fixtures.getFixtureSchedules(),
  pauseSchedule: async (name) => {
    fixtures.mutateFixtureSchedulePause(name, true);
    return { ok: true };
  },
  resumeSchedule: async (name) => {
    fixtures.mutateFixtureSchedulePause(name, false);
    return { ok: true };
  },
  runScheduleNow: async (name) => ({ fired: fixtures.mutateFixtureScheduleRun(name) }),
};
