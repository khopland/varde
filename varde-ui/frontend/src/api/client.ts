import * as fixtures from './fixtures';
import type {
  AttemptSummary,
  BulkAction,
  BulkPreview,
  Capabilities,
  FeedDetail,
  FeedPeekPage,
  FeedSummary,
  FlowAction,
  FlowRunDetail,
  FlowRunSummary,
  FlowWorkflowCounts,
  IndexStats,
  NodeSummary,
  Overview,
  RateLimitEntry,
  ScheduleSummary,
  SnapshotPoint,
  TaskDetail,
  TaskSummary,
} from './types';

const TOKEN_STORAGE_KEY = 'varde_ui_bearer_token';
export const IS_FIXTURES_MODE = import.meta.env.VITE_FIXTURES === 'true';

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export function getAuthToken(): string {
  try {
    return sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? '';
  } catch {
    return '';
  }
}

export function setAuthToken(token: string): void {
  try {
    if (token.trim()) {
      sessionStorage.setItem(TOKEN_STORAGE_KEY, token.trim());
    } else {
      sessionStorage.removeItem(TOKEN_STORAGE_KEY);
    }
  } catch {
    // ignore storage errors in restricted environments
  }
}

async function request<T>(path: string, method: 'GET' | 'POST' = 'GET'): Promise<T> {
  const headers: Record<string, string> = {
    Accept: 'application/json',
  };
  const token = getAuthToken();
  if (token) {
    headers['Authorization'] = `Bearer ${token}`;
  }
  if (method === 'POST') {
    headers['X-Varde-Csrf'] = '1';
  }
  const response = await fetch(path, { method, headers });
  const text = await response.text();
  let parsed: unknown = null;
  if (text) {
    try {
      parsed = JSON.parse(text);
    } catch {
      parsed = { error: text };
    }
  }
  if (!response.ok) {
    const errMsg =
      typeof parsed === 'object' && parsed !== null && 'error' in parsed && typeof (parsed as { error: unknown }).error === 'string'
        ? (parsed as { error: string }).error
        : `HTTP ${response.status}`;
    throw new ApiError(response.status, errMsg);
  }
  return parsed as T;
}

function qs(params: Record<string, string | number | undefined | null>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== '') {
      sp.set(k, String(v));
    }
  }
  const s = sp.toString();
  return s ? `?${s}` : '';
}

export function mapBackendState(raw: string): TaskSummary['state'] {
  const s = raw.toUpperCase();
  if (s === 'ACTIVE' || s === 'RUNNING') return 'RUNNING';
  if (s === 'SCHEDULED' || s === 'RETRY') return 'RETRY';
  if (s === 'SUSPENDED') return 'SUSPENDED';
  if (s === 'DEAD_LETTER' || s === 'FAILED' || s === 'EXHAUSTED') return 'FAILED';
  if (s === 'COMPLETED' || s === 'SUCCEEDED' || s === 'DONE' || s === 'FILTERED') return 'DONE';
  if (s === 'CANCELLED' || s === 'CANCELED' || s === 'DISCARDED' || s === 'EXPIRED') return 'CANCELED';
  return 'READY';
}

export function toQueueStateParam(state?: string): string | undefined {
  if (!state) return undefined;
  const s = state.toUpperCase();
  if (s === 'RUNNING') return 'ACTIVE';
  if (s === 'RETRY') return 'SCHEDULED';
  if (s === 'READY') return 'READY';
  if (s === 'SUSPENDED') return 'SUSPENDED';
  return undefined;
}

/** Queue states a task can be in: the ones the tasks list pages through and bulk cancel can target. */
export const QUEUE_STATES: readonly string[] = ['READY', 'RUNNING', 'RETRY', 'SUSPENDED'];

export interface BulkTarget {
  scope: 'DEAD_LETTER' | 'QUEUE';
  queueState?: string;
}

export function resolveBulkTarget(action: BulkAction, state?: string): BulkTarget | null {
  if (action === 'retry' || action === 'delete') {
    if (state && state !== 'FAILED') return null;
    return { scope: 'DEAD_LETTER' };
  }
  if (action === 'suspend') {
    // Only waiting tasks can be suspended: ready or scheduled, never running ones
    if (state && state !== 'READY' && state !== 'RETRY') return null;
    return { scope: 'QUEUE', queueState: toQueueStateParam(state) };
  }
  if (action === 'resume') {
    if (state && state !== 'SUSPENDED') return null;
    return { scope: 'QUEUE', queueState: 'SUSPENDED' };
  }
  if (state && !QUEUE_STATES.includes(state)) {
    return null;
  }
  return { scope: 'QUEUE', queueState: toQueueStateParam(state) };
}

export function rateToPermitsPerMs(ratePerSec: number): { permits: number; perMs: number } {
  if (!Number.isFinite(ratePerSec) || ratePerSec <= 0) {
    return { permits: 1, perMs: 1000 };
  }
  if (Number.isInteger(ratePerSec)) {
    return { permits: Math.max(1, ratePerSec), perMs: 1000 };
  }
  if (ratePerSec < 1) {
    return { permits: 1, perMs: Math.max(1, Math.round(1000 / ratePerSec)) };
  }
  // Preserve up to 2 decimal places as exact integer permits over a scaled window
  const scaled = Math.round(ratePerSec * 100);
  const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));
  const g = gcd(scaled, 100);
  return { permits: Math.max(1, scaled / g), perMs: Math.round((100 / g) * 1000) };
}

async function mapWithConcurrency<T, R>(
  items: T[],
  concurrency: number,
  fn: (item: T) => Promise<R>,
): Promise<R[]> {
  const out: R[] = new Array(items.length);
  let next = 0;
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (next < items.length) {
      const idx = next++;
      out[idx] = await fn(items[idx]);
    }
  });
  await Promise.all(workers);
  return out;
}

interface RawTaskSummary {
  taskId: number;
  topic: string;
  identifier: string;
  state: string;
  claims: number;
  failures: number;
  parentId: number | null;
  rootId: number | null;
  createdAt: string;
  completedAt: string | null;
  lastError: string | null;
}

function adaptTaskSummary(r: RawTaskSummary): TaskSummary {
  return {
    id: r.taskId,
    topic: r.topic,
    state: mapBackendState(r.state),
    attempt: Math.max(r.claims, r.failures),
    maxAttempts: Math.max(r.claims, r.failures, 1),
    priority: 0,
    dedupKey: r.identifier || null,
    runAt: r.createdAt,
    lockedBy: null,
    createdAt: r.createdAt,
    updatedAt: r.completedAt ?? r.createdAt,
    parentId: r.parentId,
    rootId: r.rootId,
    lastError: r.lastError,
  };
}

export const api = {
  capabilities: async (): Promise<Capabilities> => {
    if (IS_FIXTURES_MODE) return fixtures.fixtureCapabilities;
    const raw = await request<{
      flow: boolean;
      flowAdmin?: boolean;
      feed: boolean;
      feedAdmin?: boolean;
      recurring: boolean;
      writable: boolean;
    }>('/api/capabilities');
    return {
      flows: raw.flow,
      flowAdmin: Boolean(raw.flowAdmin),
      feeds: raw.feed,
      feedAdmin: Boolean(raw.feedAdmin),
      schedules: raw.recurring,
      canMutate: raw.writable,
    };
  },

  overview: async (): Promise<Overview> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureOverview();
    const [rawTopics, rawNodes] = await Promise.all([
      request<
        Array<{
          name: string;
          ordering: string;
          ready: number;
          active: number;
          scheduled: number;
          suspended?: number;
          deadLetter: number;
          paused: boolean;
        }>
      >('/api/topics'),
      request<Array<{ alive: boolean }>>('/api/nodes'),
    ]);
    const topics = rawTopics.map((t) => ({
      topic: t.name,
      ready: t.ready,
      running: t.active,
      retry: t.scheduled,
      suspended: t.suspended ?? 0,
      failed: t.deadLetter,
      done: 0,
      canceled: 0,
      paused: t.paused,
      oldestReadyAt: null,
    }));
    return {
      ready: topics.reduce((a, b) => a + b.ready, 0),
      running: topics.reduce((a, b) => a + b.running, 0),
      retry: topics.reduce((a, b) => a + b.retry, 0),
      suspended: topics.reduce((a, b) => a + b.suspended, 0),
      failed: topics.reduce((a, b) => a + b.failed, 0),
      done: 0,
      canceled: 0,
      liveNodes: rawNodes.filter((n) => n.alive).length,
      pausedTopics: topics.filter((t) => t.paused).length,
      topics,
    };
  },

  snapshots: async (topic?: string, _limit = 60): Promise<SnapshotPoint[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureSnapshots();
    const raw = await request<
      Array<{
        topic: string;
        ready: number;
        active: number;
        scheduled: number;
        deadLetter: number;
        failing: number;
        oldestReadyAt: string | null;
        takenAt: string;
      }>
    >('/api/snapshots');
    const filtered = topic ? raw.filter((s) => s.topic === topic) : raw;
    return filtered.map((s) => ({
      capturedAt: s.takenAt,
      topic: s.topic,
      ready: s.ready,
      running: s.active,
      retry: s.scheduled,
      failed: s.deadLetter,
      done: 0,
      oldestReadyAgeMs: s.oldestReadyAt
        ? Math.max(0, new Date(s.takenAt).getTime() - new Date(s.oldestReadyAt).getTime())
        : 0,
    }));
  },

  nodes: async (): Promise<NodeSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureNodes();
    const raw = await request<
      Array<{
        id: number;
        name: string;
        alive: boolean;
        startedAt: string;
        heartbeatAt: string;
      }>
    >('/api/nodes');
    return raw.map((n) => ({
      nodeId: n.name || `node-${n.id}`,
      lastSeenAt: n.heartbeatAt,
      startedAt: n.startedAt,
      maxInflight: 0,
      inflight: 0,
      live: n.alive,
    }));
  },

  indexStats: async (): Promise<IndexStats[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureIndexStats();
    const raw = await request<
      Array<{ name: string; sizeBytes: number; estimatedBloat: number; valid: boolean }>
    >('/api/index-stats');
    return raw.map((s) => ({
      indexName: s.name,
      tableName: 'varde.run_queue',
      indexBytes: s.sizeBytes,
      tableBytes: Math.max(s.sizeBytes, s.estimatedBloat),
      valid: s.valid,
    }));
  },

  tasks: async (params: {
    topic?: string;
    state?: string;
    dedupKey?: string;
    limit?: number;
    after?: number;
  }): Promise<TaskSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureTasks(params);
    if (params.dedupKey) {
      const found = await request<RawTaskSummary[]>(
        `/api/tasks/search${qs({ identifier: params.dedupKey, limit: params.limit ?? 50 })}`,
      );
      return found.map(adaptTaskSummary);
    }
    const topicsToQuery = params.topic
      ? [params.topic]
      : (
          await request<
            Array<{
              name: string;
              ready: number;
              active: number;
              scheduled: number;
              suspended?: number;
              deadLetter: number;
            }>
          >('/api/topics')
        )
          .filter((t) => {
            if (params.state === 'FAILED') return t.deadLetter > 0;
            if (params.state === 'READY') return t.ready > 0;
            if (params.state === 'RUNNING') return t.active > 0;
            if (params.state === 'RETRY') return t.scheduled > 0;
            if (params.state === 'SUSPENDED') return (t.suspended ?? 0) > 0;
            return true;
          })
          .map((t) => t.name);

    const limit = params.limit ?? 50;
    const perTopicLimit = params.topic ? limit : Math.max(10, Math.ceil(limit / Math.max(topicsToQuery.length, 1)));
    const afterParam = params.topic && params.after && params.after > 0 ? params.after : undefined;

    const batches = await mapWithConcurrency(topicsToQuery, 6, async (topicName) => {
      const enc = encodeURIComponent(topicName);
      const rows: TaskSummary[] = [];
      if (params.state === 'FAILED') {
        const dls = await request<
          Array<{ taskId: number; identifier: string; failures: number; deadAt: string; lastError: string | null }>
        >(`/api/topics/${enc}/dead-letters${qs({ limit: perTopicLimit })}`);
        for (const d of dls) {
          rows.push({
            id: d.taskId,
            topic: topicName,
            state: 'FAILED',
            attempt: d.failures,
            maxAttempts: d.failures,
            priority: 0,
            dedupKey: d.identifier || null,
            runAt: d.deadAt,
            lockedBy: null,
            createdAt: d.deadAt,
            updatedAt: d.deadAt,
            parentId: null,
            rootId: null,
            lastError: d.lastError,
          });
        }
      } else if (params.state === 'DONE' || params.state === 'CANCELED') {
        const outs = await request<
          Array<{
            taskId: number;
            identifier: string;
            outcome: string;
            failures: number;
            completedAt: string;
            lastError: string | null;
          }>
        >(`/api/topics/${enc}/outcomes${qs({ limit: perTopicLimit })}`);
        for (const o of outs) {
          const mapped = mapBackendState(o.outcome);
          if (params.state && mapped !== params.state) continue;
          rows.push({
            id: o.taskId,
            topic: topicName,
            state: mapped,
            attempt: o.failures,
            maxAttempts: Math.max(o.failures, 1),
            priority: 0,
            dedupKey: o.identifier || null,
            runAt: o.completedAt,
            lockedBy: null,
            createdAt: o.completedAt,
            updatedAt: o.completedAt,
            parentId: null,
            rootId: null,
            lastError: o.lastError,
          });
        }
      } else {
        const qState = toQueueStateParam(params.state);
        const queued = await request<
          Array<{
            taskId: number;
            identifier: string;
            state: string;
            priority: number;
            claims: number;
            failures: number;
            runAt: string;
            node: string | null;
          }>
        >(`/api/topics/${enc}/tasks${qs({ state: qState, after: afterParam, limit: perTopicLimit })}`);
        for (const q of queued) {
          rows.push({
            id: q.taskId,
            topic: topicName,
            state: mapBackendState(q.state),
            attempt: q.claims,
            maxAttempts: Math.max(q.claims, q.failures, 1),
            priority: q.priority,
            dedupKey: q.identifier || null,
            runAt: q.runAt,
            lockedBy: q.node,
            createdAt: q.runAt,
            updatedAt: q.runAt,
            parentId: null,
            rootId: null,
            lastError: null,
          });
        }
      }
      return rows;
    });
    return batches.flat().slice(0, limit);
  },

  taskDetail: async (id: number): Promise<TaskDetail> => {
    if (IS_FIXTURES_MODE) {
      const detail = fixtures.getFixtureTaskDetail(id);
      if (!detail) throw new ApiError(404, 'task not found');
      return detail;
    }
    const raw = await request<{
      summary: RawTaskSummary;
      payload: {
        payloadText: string | null;
        headers: unknown;
        priority: number | null;
        runAt: string | null;
        lockedBy: string | null;
        checkpoints: Array<{ seq: number; name: string; valueType: string | null; createdAt: string }>;
      } | null;
    }>(`/api/tasks/${id}`);
    const base = adaptTaskSummary(raw.summary);
    const checkpoints: Record<string, string> = {};
    for (const c of raw.payload?.checkpoints ?? []) {
      checkpoints[`#${c.seq} ${c.name}`] = JSON.stringify({ valueType: c.valueType, createdAt: c.createdAt });
    }
    return {
      ...base,
      priority: raw.payload?.priority ?? base.priority,
      runAt: raw.payload?.runAt ?? base.runAt,
      lockedBy: raw.payload?.lockedBy ?? base.lockedBy,
      payload: raw.payload?.payloadText ?? null,
      headers: raw.payload?.headers != null ? JSON.stringify(raw.payload.headers) : null,
      checkpoints,
    };
  },

  taskAttempts: async (id: number): Promise<AttemptSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureAttempts(id);
    const raw = await request<
      Array<{ attempt: number; failedAt: string; node: string | null; kind: string; error: string | null }>
    >(`/api/tasks/${id}/attempts`);
    return raw.map((a) => ({
      attempt: a.attempt,
      nodeId: a.node ?? 'unknown',
      startedAt: a.failedAt,
      finishedAt: a.failedAt,
      outcome: a.kind,
      error: a.error,
    }));
  },

  taskTree: async (id: number): Promise<TaskSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureTree(id);
    const raw = await request<RawTaskSummary[]>(`/api/tasks/${id}/lineage`);
    return raw.map(adaptTaskSummary);
  },

  retryTask: async (id: number): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'READY') ? 1 : 0 };
    const res = await request<{ revived: number }>(`/api/dead-letters/${id}/revive`, 'POST');
    return { affected: res.revived };
  },

  discardTask: async (id: number): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'CANCELED') ? 1 : 0 };
    const res = await request<{ discarded: number }>(`/api/dead-letters/${id}/discard`, 'POST');
    return { affected: res.discarded };
  },

  cancelTask: async (id: number): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'CANCELED') ? 1 : 0 };
    const res = await request<{ cancelled: number }>(`/api/tasks/${id}/cancel`, 'POST');
    return { affected: res.cancelled };
  },

  runNowTask: async (id: number): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'READY') ? 1 : 0 };
    const res = await request<{ promoted: number }>(`/api/tasks/${id}/run-now`, 'POST');
    return { affected: res.promoted };
  },

  suspendTask: async (id: number, reason?: string): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'SUSPENDED') ? 1 : 0 };
    const res = await request<{ suspended: number }>(
      `/api/tasks/${id}/suspend${qs({ reason: reason?.trim() })}`,
      'POST',
    );
    return { affected: res.suspended };
  },

  resumeTask: async (id: number): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) return { affected: fixtures.mutateFixtureTaskState(id, 'READY') ? 1 : 0 };
    const res = await request<{ resumed: number }>(`/api/tasks/${id}/resume`, 'POST');
    return { affected: res.resumed };
  },

  pauseTopic: async (topic: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureTopicPause(topic, true);
      return { ok: true };
    }
    await request(`/api/topics/${encodeURIComponent(topic)}/pause`, 'POST');
    return { ok: true };
  },

  resumeTopic: async (topic: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureTopicPause(topic, false);
      return { ok: true };
    }
    await request(`/api/topics/${encodeURIComponent(topic)}/resume`, 'POST');
    return { ok: true };
  },

  deleteTopic: async (topic: string): Promise<{ deleted: boolean; outcomes: number }> => {
    if (IS_FIXTURES_MODE) return { deleted: true, outcomes: 0 };
    return request<{ deleted: boolean; outcomes: number }>(
      `/api/topics/${encodeURIComponent(topic)}/delete`,
      'POST',
    );
  },

  rateLimits: async (): Promise<RateLimitEntry[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureRateLimits();
    const raw = await request<
      Array<{ topic: string; permits: number; perMs: number; burst: number; updatedAt: string }>
    >('/api/rate-limits');
    return raw.map((r) => ({
      topic: r.topic,
      ratePerSec: r.perMs > 0 ? Number(((r.permits * 1000) / r.perMs).toFixed(2)) : r.permits,
      burst: r.burst,
      tokens: r.burst,
      refilledAt: r.updatedAt,
    }));
  },

  setRateLimit: async (topic: string, ratePerSec: number, burst: number): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: true };
    const { permits, perMs } = rateToPermitsPerMs(ratePerSec);
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit${qs({ permits, perMs, burst })}`, 'POST');
    return { ok: true };
  },

  clearRateLimit: async (topic: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: true };
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit/clear`, 'POST');
    return { ok: true };
  },

  bulkPreview: async (
    action: BulkAction,
    params: { topic?: string; state?: string; limit?: number },
  ): Promise<BulkPreview> => {
    const target = resolveBulkTarget(action, params.state);
    if (!target || !params.topic) return { count: 0, ids: [] };
    if (IS_FIXTURES_MODE) return fixtures.previewFixtureBulk(action, params);
    const raw = await request<{ count: number; samples: RawTaskSummary[] }>(
      `/api/topics/${encodeURIComponent(params.topic)}/preview${qs({
        scope: target.scope,
        state: target.queueState,
        limit: params.limit ?? 20,
      })}`,
    );
    return { count: raw.count, ids: raw.samples.map((s) => s.taskId) };
  },

  bulkAction: async (
    action: BulkAction,
    params: { topic?: string; state?: string; limit?: number },
  ): Promise<{ affected: number }> => {
    const target = resolveBulkTarget(action, params.state);
    if (!target) {
      throw new ApiError(400, `Bulk ${action} is not supported for state ${params.state}`);
    }
    if (IS_FIXTURES_MODE) {
      const p = fixtures.previewFixtureBulk(action, params);
      return { affected: p.count };
    }
    if (!params.topic) throw new ApiError(400, 'Select a topic before running bulk actions');
    const enc = encodeURIComponent(params.topic);
    const batchSize = Math.min(params.limit ?? 500, 500);
    const maxBatches = 20;
    let total = 0;

    for (let i = 0; i < maxBatches; i++) {
      let step = 0;
      if (action === 'retry') {
        const res = await request<{ revived: number }>(
          `/api/topics/${enc}/dead-letters/revive${qs({ limit: batchSize })}`,
          'POST',
        );
        step = res.revived;
      } else if (action === 'delete') {
        const res = await request<{ discarded: number }>(
          `/api/topics/${enc}/dead-letters/discard${qs({ limit: batchSize })}`,
          'POST',
        );
        step = res.discarded;
      } else if (action === 'suspend') {
        const res = await request<{ suspended: number }>(
          `/api/topics/${enc}/tasks/suspend${qs({ state: target.queueState, limit: batchSize })}`,
          'POST',
        );
        step = res.suspended;
      } else if (action === 'resume') {
        const res = await request<{ resumed: number }>(
          `/api/topics/${enc}/tasks/resume${qs({ state: target.queueState, limit: batchSize })}`,
          'POST',
        );
        step = res.resumed;
      } else {
        const res = await request<{ cancelled: number }>(
          `/api/topics/${enc}/tasks/cancel${qs({ state: target.queueState, limit: batchSize })}`,
          'POST',
        );
        step = res.cancelled;
      }
      total += step;
      if (step < batchSize) break;
    }
    return { affected: total };
  },

  flowCounts: async (): Promise<FlowWorkflowCounts[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureFlowCounts();
    return request<FlowWorkflowCounts[]>('/api/flows/counts');
  },

  flows: async (params: {
    flowName?: string;
    state?: string;
    businessKey?: string;
    limit?: number;
  }): Promise<FlowRunSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureFlowRuns(params);
    const raw = await request<
      Array<{
        id: string;
        workflowName: string;
        businessKey?: string | null;
        workflowVersion: number;
        generation?: number;
        failedActivations?: number;
        cancelRequested?: boolean;
        status: string;
        errorJson: unknown;
        parentRunId: string | null;
        createdAt: string;
        updatedAt: string;
        finishedAt: string | null;
      }>
    >(
      `/api/flows${qs({
        workflow: params.flowName,
        status: params.state,
        key: params.businessKey,
        limit: params.limit ?? 50,
      })}`,
    );
    return raw.map((r) => ({
      runId: r.id,
      flowName: r.workflowName,
      flowVersion: r.workflowVersion,
      businessKey: r.businessKey ?? null,
      generation: r.generation ?? 0,
      failedActivations: r.failedActivations ?? 0,
      cancelRequested: Boolean(r.cancelRequested),
      state: r.status,
      inputJson: null,
      outputJson: null,
      error: r.errorJson ? JSON.stringify(r.errorJson) : null,
      wakeAt: null,
      waitingSignal: null,
      parentRunId: r.parentRunId,
      rootRunId: r.parentRunId ?? r.id,
      createdAt: r.createdAt,
      updatedAt: r.updatedAt,
      completedAt: r.finishedAt,
    }));
  },

  flowDetail: async (runId: string): Promise<FlowRunDetail> => {
    if (IS_FIXTURES_MODE) {
      const detail = fixtures.getFixtureFlowDetail(runId);
      if (!detail) throw new ApiError(404, 'flow run not found');
      return detail;
    }
    const raw = await request<{
      run: {
        id: string;
        workflowName: string;
        businessKey?: string | null;
        workflowVersion: number;
        generation?: number;
        failedActivations?: number;
        cancelRequested?: boolean;
        status: string;
        errorJson: unknown;
        parentRunId: string | null;
        createdAt: string;
        updatedAt: string;
        finishedAt: string | null;
      };
      inputText: string | null;
      outputText: string | null;
      events: Array<{
        generation: number;
        branchPath: string;
        seq: number;
        kind: string;
        name: string;
        status: string;
        attempt?: number;
        durationMs?: number | null;
        payloadText: string | null;
        errorJson?: unknown;
        createdAt: string;
      }>;
      state: Array<{ stateKey: string; payloadText: string | null }>;
      signals: Array<{
        id: number;
        signalName: string;
        dedupKey?: string | null;
        payloadText: string | null;
        receivedAt: string;
        consumedAt: string | null;
        consumedSeq?: number | null;
      }>;
      children: Array<{
        id: string;
        workflowName: string;
        businessKey?: string | null;
        workflowVersion: number;
        generation?: number;
        failedActivations?: number;
        cancelRequested?: boolean;
        status: string;
        errorJson: unknown;
        parentRunId: string | null;
        createdAt: string;
        updatedAt: string;
        finishedAt: string | null;
      }>;
    }>(`/api/flows/${encodeURIComponent(runId)}`);
    const stateMap: Record<string, string> = {};
    for (const s of raw.state) {
      stateMap[s.stateKey] = s.payloadText ?? '';
    }
    return {
      run: {
        runId: raw.run.id,
        flowName: raw.run.workflowName,
        flowVersion: raw.run.workflowVersion,
        businessKey: raw.run.businessKey ?? null,
        generation: raw.run.generation ?? 0,
        failedActivations: raw.run.failedActivations ?? 0,
        cancelRequested: Boolean(raw.run.cancelRequested),
        state: raw.run.status,
        inputJson: raw.inputText,
        outputJson: raw.outputText,
        error: raw.run.errorJson ? JSON.stringify(raw.run.errorJson) : null,
        wakeAt: null,
        waitingSignal: null,
        parentRunId: raw.run.parentRunId,
        rootRunId: raw.run.parentRunId ?? raw.run.id,
        createdAt: raw.run.createdAt,
        updatedAt: raw.run.updatedAt,
        completedAt: raw.run.finishedAt,
      },
      events: raw.events.map((e) => ({
        generation: e.generation,
        branchPath: e.branchPath,
        seq: e.seq,
        kind: e.kind,
        status: e.status,
        stepName: e.name || null,
        attempt: e.attempt ?? 1,
        durationMs: e.durationMs ?? null,
        payloadJson: e.payloadText,
        errorJson: e.errorJson ? JSON.stringify(e.errorJson) : null,
        taskId: null,
        childRunId: null,
        createdAt: e.createdAt,
      })),
      state: stateMap,
      signals: raw.signals.map((s) => ({
        id: s.id,
        name: s.signalName,
        dedupKey: s.dedupKey ?? null,
        payloadJson: s.payloadText,
        receivedAt: s.receivedAt,
        consumedAt: s.consumedAt,
        consumedSeq: s.consumedSeq ?? null,
      })),
      children: raw.children.map((c) => ({
        runId: c.id,
        flowName: c.workflowName,
        flowVersion: c.workflowVersion,
        businessKey: c.businessKey ?? null,
        generation: c.generation ?? 0,
        failedActivations: c.failedActivations ?? 0,
        cancelRequested: Boolean(c.cancelRequested),
        state: c.status,
        inputJson: null,
        outputJson: null,
        error: c.errorJson ? JSON.stringify(c.errorJson) : null,
        wakeAt: null,
        waitingSignal: null,
        parentRunId: c.parentRunId,
        rootRunId: raw.run.id,
        createdAt: c.createdAt,
        updatedAt: c.updatedAt,
        completedAt: c.finishedAt,
      })),
    };
  },

  flowAction: async (runId: string, action: FlowAction, reason?: string): Promise<{ updated: boolean }> => {
    if (IS_FIXTURES_MODE) {
      return { updated: fixtures.mutateFixtureFlowAction(runId, action, reason) };
    }
    return request<{ updated: boolean }>(
      `/api/flows/runs/${encodeURIComponent(runId)}/${action}${qs({ reason: reason?.trim() || undefined })}`,
      'POST',
    );
  },

  feeds: async (): Promise<FeedSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureFeeds();
    const raw = await request<
      Array<{
        feedName: string;
        paused: boolean;
        partitionCount: number;
        pausedPartitions: number;
        failingPartitions: number;
        itemsIngested: number;
        updatedAt: string;
      }>
    >('/api/feeds');
    return raw.map((f) => ({
      name: f.feedName,
      paused: f.paused,
      partitionCount: f.partitionCount,
      activeLeases: Math.max(0, f.partitionCount - f.pausedPartitions),
      errorCount: f.failingPartitions,
      totalProcessed: f.itemsIngested,
      pendingReplays: 0,
      lastUpdatedAt: f.updatedAt,
    }));
  },

  feedDetail: async (name: string): Promise<FeedDetail> => {
    if (IS_FIXTURES_MODE) {
      const detail = fixtures.getFixtureFeedDetail(name);
      if (!detail) throw new ApiError(404, 'feed not found');
      return detail;
    }
    const raw = await request<{
      summary: { feedName: string; paused: boolean };
      partitions: Array<{
        partitionName: string;
        cursorValue: string | null;
        paused: boolean;
        itemsIngested: number;
        failures: number;
        lastError: string | null;
        lastPolledAt: string | null;
        lastMovedAt: string | null;
      }>;
      replays: Array<{
        id: string;
        partitionName: string;
        fromCursor: string;
        toCursor: string;
        status: string;
        itemsReplayed: number;
        createdAt: string;
        finishedAt: string | null;
      }>;
      history: Array<{
        id: number;
        partitionName: string | null;
        action: string;
        detail: string | null;
        occurredAt: string;
      }>;
    }>(`/api/feeds/${encodeURIComponent(name)}`);
    return {
      name: raw.summary.feedName,
      paused: raw.summary.paused,
      partitions: raw.partitions.map((p) => ({
        feedName: raw.summary.feedName,
        partitionKey: p.partitionName,
        cursor: p.cursorValue ?? '',
        paused: p.paused,
        ownerNode: null,
        leaseUntil: null,
        leaseActive: !p.paused,
        consecutiveErrors: p.failures,
        lastError: p.lastError,
        nextPollAt: p.lastPolledAt,
        itemsProcessed: p.itemsIngested,
        updatedAt: p.lastMovedAt ?? p.lastPolledAt,
      })),
      replays: raw.replays.map((r) => ({
        id: r.id,
        feedName: raw.summary.feedName,
        partitionKey: r.partitionName,
        fromCursor: r.fromCursor,
        toCursor: r.toCursor,
        state: r.status,
        itemsReplayed: r.itemsReplayed,
        error: null,
        createdAt: r.createdAt,
        completedAt: r.finishedAt,
      })),
      history: raw.history.map((h) => ({
        id: h.id,
        feedName: raw.summary.feedName,
        partitionKey: h.partitionName ?? 'feed',
        cursor: h.detail ? `${h.action}: ${h.detail}` : h.action,
        itemsCount: 0,
        recordedAt: h.occurredAt,
      })),
    };
  },

  pauseFeed: async (name: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureFeedPause(name, true);
      return { ok: true };
    }
    await request(`/api/feeds/${encodeURIComponent(name)}/pause`, 'POST');
    return { ok: true };
  },

  resumeFeed: async (name: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureFeedPause(name, false);
      return { ok: true };
    }
    await request(`/api/feeds/${encodeURIComponent(name)}/resume`, 'POST');
    return { ok: true };
  },

  pauseFeedPartition: async (name: string, partition: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureFeedPartitionPause(name, partition, true);
      return { ok: true };
    }
    await request(
      `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/pause`,
      'POST',
    );
    return { ok: true };
  },

  resumeFeedPartition: async (name: string, partition: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureFeedPartitionPause(name, partition, false);
      return { ok: true };
    }
    await request(
      `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/resume`,
      'POST',
    );
    return { ok: true };
  },

  pollFeedNow: async (name: string, partition?: string): Promise<{ triggered: boolean }> => {
    if (IS_FIXTURES_MODE) return { triggered: true };
    const path = partition
      ? `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/poll-now`
      : `/api/feeds/${encodeURIComponent(name)}/poll-now`;
    return request<{ triggered: boolean }>(path, 'POST');
  },

  resetFeed: async (name: string, partition?: string): Promise<{ reset: boolean }> => {
    if (IS_FIXTURES_MODE) return { reset: true };
    const path = partition
      ? `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/reset`
      : `/api/feeds/${encodeURIComponent(name)}/reset`;
    return request<{ reset: boolean }>(path, 'POST');
  },

  completeFeed: async (name: string, partition?: string): Promise<{ completed: boolean }> => {
    if (IS_FIXTURES_MODE) return { completed: true };
    const path = partition
      ? `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/complete`
      : `/api/feeds/${encodeURIComponent(name)}/complete`;
    return request<{ completed: boolean }>(path, 'POST');
  },

  skipFailingFeed: async (name: string, count = 1): Promise<{ skipped: number }> => {
    if (IS_FIXTURES_MODE) return { skipped: count };
    return request<{ skipped: number }>(
      `/api/feeds/${encodeURIComponent(name)}/skip-failing${qs({ count })}`,
      'POST',
    );
  },

  clearFeedDedup: async (name: string, partition?: string): Promise<{ cleared: number }> => {
    if (IS_FIXTURES_MODE) return { cleared: 0 };
    const path = partition
      ? `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/dedup/clear`
      : `/api/feeds/${encodeURIComponent(name)}/dedup/clear`;
    return request<{ cleared: number }>(path, 'POST');
  },

  seekFeedPartition: async (
    name: string,
    partition: string,
    target: { cursor?: string; time?: string; position?: 'beginning' | 'latest' },
  ): Promise<{ sought: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureFeedSeek(name, partition, target);
      return { sought: true };
    }
    return request<{ sought: boolean }>(
      `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/seek${qs({
        cursor: target.cursor?.trim() || undefined,
        time: target.time?.trim() || undefined,
        position: target.position,
      })}`,
      'POST',
    );
  },

  startFeedReplay: async (
    name: string,
    params: { partition: string; fromCursor?: string; toCursor?: string; fromTime?: string; toTime?: string },
  ): Promise<{ replayId: string }> => {
    if (IS_FIXTURES_MODE) {
      return { replayId: fixtures.mutateFixtureFeedReplayStart(name, params) };
    }
    return request<{ replayId: string }>(
      `/api/feeds/${encodeURIComponent(name)}/replays${qs({
        partition: params.partition,
        fromCursor: params.fromCursor?.trim() || undefined,
        toCursor: params.toCursor?.trim() || undefined,
        fromTime: params.fromTime?.trim() || undefined,
        toTime: params.toTime?.trim() || undefined,
      })}`,
      'POST',
    );
  },

  cancelFeedReplay: async (name: string, replayId: string): Promise<{ cancelled: boolean }> => {
    if (IS_FIXTURES_MODE) {
      return { cancelled: fixtures.mutateFixtureFeedReplayCancel(name, replayId) };
    }
    return request<{ cancelled: boolean }>(
      `/api/feeds/${encodeURIComponent(name)}/replays/${encodeURIComponent(replayId)}/cancel`,
      'POST',
    );
  },

  peekFeedPartition: async (
    name: string,
    partition: string,
    params: { from?: 'current' | 'beginning' | 'latest'; cursor?: string; backward?: boolean; limit?: number } = {},
  ): Promise<FeedPeekPage> => {
    if (IS_FIXTURES_MODE) {
      return fixtures.getFixtureFeedPeek(name, partition, params);
    }
    return request<FeedPeekPage>(
      `/api/feeds/${encodeURIComponent(name)}/partitions/${encodeURIComponent(partition)}/peek${qs({
        from: params.cursor ? undefined : params.from ?? 'current',
        cursor: params.cursor?.trim() || undefined,
        backward: params.backward ? 'true' : undefined,
        limit: params.limit ?? 20,
      })}`,
    );
  },

  schedules: async (): Promise<ScheduleSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureSchedules();
    const raw = await request<
      Array<{
        name: string;
        topicName: string;
        cronExpr: string | null;
        intervalMs: number | null;
        zoneId: string;
        paused: boolean;
        nextFireAt: string;
        lastFiredAt: string | null;
        updatedAt: string;
      }>
    >('/api/schedules');
    return raw.map((s) => ({
      name: s.name,
      topic: s.topicName,
      cron: s.cronExpr ?? (s.intervalMs ? `every ${s.intervalMs}ms` : '—'),
      timezone: s.zoneId,
      payload: null,
      paused: s.paused,
      nextRunAt: s.nextFireAt,
      lastRunAt: s.lastFiredAt,
      lastTaskId: null,
      createdAt: null,
      updatedAt: s.updatedAt,
    }));
  },

  pauseSchedule: async (name: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureSchedulePause(name, true);
      return { ok: true };
    }
    await request(`/api/schedules/${encodeURIComponent(name)}/pause`, 'POST');
    return { ok: true };
  },

  resumeSchedule: async (name: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) {
      fixtures.mutateFixtureSchedulePause(name, false);
      return { ok: true };
    }
    await request(`/api/schedules/${encodeURIComponent(name)}/resume`, 'POST');
    return { ok: true };
  },
};
