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
  queueSample: async () => fixtures.getFixtureQueueSample(),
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
  taskTree: async (id) => fixtures.getFixtureTree(id),
  exportTask: async (id) => {
    const detail = found(fixtures.getFixtureTaskDetail(id), 'task');
    return JSON.stringify(
      {
        schemaVersion: 1,
        taskId: detail.id,
        topic: detail.topic,
        identifier: detail.identifier ?? `task-${detail.id}`,
        state: detail.state.toLowerCase(),
        createdAt: detail.createdAt,
        contentType: detail.contentType ?? 'json',
        payload: detail.payload ? { encoding: 'utf-8', data: detail.payload } : null,
        headers: detail.headers ? JSON.parse(detail.headers) : {},
        cursor: null,
        once: {},
        signals: {},
        attempts: [],
      },
      null,
      2,
    );
  },
  retryTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'READY')),
  discardTask: async (id) => affected(fixtures.mutateFixtureTaskState(id, 'CANCELED')),
  reviveWithPayload: async (id) => {
    if (!fixtures.mutateFixtureTaskState(id, 'READY')) throw new ApiError(404, 'not_found');
    return { taskId: id };
  },
  decodeCheck: async (topic) => fixtures.getFixtureDecodeChecks(topic),
  deadLetterGroups: async () => [],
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
  setConcurrency: async (topic, perNode) => {
    fixtures.setFixtureConcurrency(topic, perNode);
    return { ok: true };
  },
  clearConcurrency: async (topic) => {
    fixtures.setFixtureConcurrency(topic, null);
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
