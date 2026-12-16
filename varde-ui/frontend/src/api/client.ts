import * as fixtures from './fixtures';
import type {
  AttemptSummary,
  BatchDetail,
  BatchSummary,
  BulkPreview,
  Capabilities,
  FeedDetail,
  FeedSummary,
  FlowRunDetail,
  FlowRunSummary,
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

function mapBackendState(raw: string): TaskSummary['state'] {
  const s = raw.toUpperCase();
  if (s === 'ACTIVE' || s === 'RUNNING') return 'RUNNING';
  if (s === 'SCHEDULED' || s === 'RETRY') return 'RETRY';
  if (s === 'DEAD_LETTER' || s === 'FAILED' || s === 'EXHAUSTED') return 'FAILED';
  if (s === 'COMPLETED' || s === 'SUCCEEDED' || s === 'DONE' || s === 'FILTERED') return 'DONE';
  if (s === 'CANCELLED' || s === 'CANCELED' || s === 'DISCARDED' || s === 'EXPIRED') return 'CANCELED';
  return 'READY';
}

function toQueueStateParam(state?: string): string | undefined {
  if (!state) return undefined;
  const s = state.toUpperCase();
  if (s === 'RUNNING') return 'ACTIVE';
  if (s === 'RETRY') return 'SCHEDULED';
  if (s === 'READY') return 'READY';
  return undefined;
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
  progress: number | null;
  progressMessage: string | null;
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
    progress: r.progress,
    progressMessage: r.progressMessage,
  };
}

export const api = {
  capabilities: async (): Promise<Capabilities> => {
    if (IS_FIXTURES_MODE) return fixtures.fixtureCapabilities;
    const raw = await request<{ flow: boolean; feed: boolean; recurring: boolean; writable: boolean }>(
      '/api/capabilities',
    );
    return {
      flows: raw.flow,
      feeds: raw.feed,
      schedules: raw.recurring,
      batches: true,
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
    offset?: number;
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
      : (await request<Array<{ name: string }>>('/api/topics')).slice(0, 8).map((t) => t.name);

    const perTopicLimit = params.topic ? (params.limit ?? 50) : Math.max(10, Math.ceil((params.limit ?? 50) / Math.max(topicsToQuery.length, 1)));
    const results: TaskSummary[] = [];

    for (const topicName of topicsToQuery) {
      const enc = encodeURIComponent(topicName);
      if (params.state === 'FAILED') {
        const dls = await request<
          Array<{ taskId: number; identifier: string; failures: number; deadAt: string; lastError: string | null }>
        >(`/api/topics/${enc}/dead-letters${qs({ limit: perTopicLimit })}`);
        for (const d of dls) {
          results.push({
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
            progress: null,
            progressMessage: null,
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
          results.push({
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
            progress: null,
            progressMessage: null,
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
            progress: number | null;
          }>
        >(`/api/topics/${enc}/tasks${qs({ state: qState, limit: perTopicLimit })}`);
        for (const q of queued) {
          results.push({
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
            progress: q.progress,
            progressMessage: null,
          });
        }
      }
    }
    return results.slice(0, params.limit ?? 50);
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
        batchId: number | null;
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
      payload: raw.payload?.payloadText ?? null,
      headers: raw.payload?.headers != null ? JSON.stringify(raw.payload.headers) : null,
      batchId: raw.payload?.batchId ?? null,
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

  retryTask: async (id: number): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: fixtures.mutateFixtureTaskState(id, 'READY') };
    await request(`/api/dead-letters/${id}/revive`, 'POST');
    return { ok: true };
  },

  cancelTask: async (id: number): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: fixtures.mutateFixtureTaskState(id, 'CANCELED') };
    await request(`/api/tasks/${id}/cancel`, 'POST');
    return { ok: true };
  },

  runNowTask: async (id: number): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: fixtures.mutateFixtureTaskState(id, 'READY') };
    await request(`/api/tasks/${id}/run-now`, 'POST');
    return { ok: true };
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
    const permits = Math.max(1, Math.round(ratePerSec));
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit${qs({ permits, perMs: 1000, burst })}`, 'POST');
    return { ok: true };
  },

  clearRateLimit: async (topic: string): Promise<{ ok: boolean }> => {
    if (IS_FIXTURES_MODE) return { ok: true };
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit/clear`, 'POST');
    return { ok: true };
  },

  bulkPreview: async (params: { topic?: string; state?: string; limit?: number }): Promise<BulkPreview> => {
    if (IS_FIXTURES_MODE) return fixtures.previewFixtureBulk(params);
    if (!params.topic) return { count: 0, ids: [] };
    const scope = params.state === 'FAILED' ? 'DEAD_LETTER' : 'QUEUE';
    const raw = await request<{ count: number; samples: RawTaskSummary[] }>(
      `/api/topics/${encodeURIComponent(params.topic)}/preview${qs({
        scope,
        state: scope === 'QUEUE' ? toQueueStateParam(params.state) : undefined,
        limit: params.limit ?? 20,
      })}`,
    );
    return { count: raw.count, ids: raw.samples.map((s) => s.taskId) };
  },

  bulkAction: async (
    action: 'retry' | 'cancel' | 'delete',
    params: { topic?: string; state?: string; limit?: number },
  ): Promise<{ affected: number }> => {
    if (IS_FIXTURES_MODE) {
      const p = fixtures.previewFixtureBulk(params);
      return { affected: p.count };
    }
    if (!params.topic) throw new ApiError(400, 'Select a topic before running bulk actions');
    const enc = encodeURIComponent(params.topic);
    if (action === 'retry') {
      const res = await request<{ revived: number }>(`/api/topics/${enc}/dead-letters/revive${qs({ limit: params.limit ?? 500 })}`, 'POST');
      return { affected: res.revived };
    }
    if (action === 'delete') {
      const res = await request<{ discarded: number }>(`/api/topics/${enc}/dead-letters/discard${qs({ limit: params.limit ?? 500 })}`, 'POST');
      return { affected: res.discarded };
    }
    const res = await request<{ cancelled: number }>(
      `/api/topics/${enc}/tasks/cancel${qs({ state: toQueueStateParam(params.state), limit: params.limit ?? 500 })}`,
      'POST',
    );
    return { affected: res.cancelled };
  },

  batches: async (_state?: string, limit = 50): Promise<BatchSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureBatches();
    const raw = await request<
      Array<{
        batchId: number;
        createdAt: string;
        finishedAt: string | null;
        result: string | null;
        total: number;
        succeeded: number;
        deadLettered: number;
        onCompleted: number | null;
      }>
    >(`/api/batches${qs({ limit })}`);
    return raw.map((b) => ({
      id: b.batchId,
      callbackTopic: b.result ?? 'batch-callback',
      callbackPayload: '',
      callbackTaskId: b.onCompleted,
      total: b.total,
      completed: b.succeeded,
      failed: b.deadLettered,
      state: b.finishedAt ? (b.deadLettered > 0 ? 'FAILED' : 'COMPLETED') : 'OPEN',
      createdAt: b.createdAt,
      completedAt: b.finishedAt,
    }));
  },

  batchDetail: async (id: number): Promise<BatchDetail> => {
    if (IS_FIXTURES_MODE) {
      const detail = fixtures.getFixtureBatchDetail(id);
      if (!detail) throw new ApiError(404, 'batch not found');
      return detail;
    }
    const raw = await request<{
      batch: {
        batchId: number;
        createdAt: string;
        finishedAt: string | null;
        result: string | null;
        total: number;
        succeeded: number;
        deadLettered: number;
        onCompleted: number | null;
      };
      children: Array<{
        taskId: number;
        topic: string;
        identifier: string;
        state: string;
        failures: number;
        createdAt: string;
        completedAt: string | null;
        lastError: string | null;
      }>;
    }>(`/api/batches/${id}`);
    return {
      batch: {
        id: raw.batch.batchId,
        callbackTopic: raw.batch.result ?? 'batch-callback',
        callbackPayload: '',
        callbackTaskId: raw.batch.onCompleted,
        total: raw.batch.total,
        completed: raw.batch.succeeded,
        failed: raw.batch.deadLettered,
        state: raw.batch.finishedAt ? (raw.batch.deadLettered > 0 ? 'FAILED' : 'COMPLETED') : 'OPEN',
        createdAt: raw.batch.createdAt,
        completedAt: raw.batch.finishedAt,
      },
      children: raw.children.map((c) => ({
        id: c.taskId,
        topic: c.topic,
        state: mapBackendState(c.state),
        attempt: c.failures,
        maxAttempts: Math.max(c.failures, 1),
        priority: 0,
        dedupKey: c.identifier || null,
        runAt: c.createdAt,
        lockedBy: null,
        createdAt: c.createdAt,
        updatedAt: c.completedAt ?? c.createdAt,
        parentId: null,
        rootId: null,
        lastError: c.lastError,
        progress: null,
        progressMessage: null,
      })),
    };
  },

  flows: async (params: { flowName?: string; state?: string; limit?: number }): Promise<FlowRunSummary[]> => {
    if (IS_FIXTURES_MODE) return fixtures.getFixtureFlowRuns(params);
    const raw = await request<
      Array<{
        id: string;
        workflowName: string;
        workflowVersion: number;
        status: string;
        errorJson: unknown;
        parentRunId: string | null;
        createdAt: string;
        updatedAt: string;
        finishedAt: string | null;
      }>
    >(`/api/flows${qs({ workflow: params.flowName, status: params.state, limit: params.limit ?? 50 })}`);
    return raw.map((r) => ({
      runId: r.id,
      flowName: r.workflowName,
      flowVersion: r.workflowVersion,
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
        workflowVersion: number;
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
        seq: number;
        kind: string;
        name: string;
        status: string;
        payloadText: string | null;
        createdAt: string;
      }>;
      state: Array<{ stateKey: string; payloadText: string | null }>;
      signals: Array<{
        id: number;
        signalName: string;
        payloadText: string | null;
        receivedAt: string;
        consumedAt: string | null;
      }>;
      children: Array<{
        id: string;
        workflowName: string;
        workflowVersion: number;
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
        seq: e.seq,
        kind: `${e.kind}_${e.status}`,
        stepName: e.name || null,
        payloadJson: e.payloadText,
        taskId: null,
        childRunId: null,
        createdAt: e.createdAt,
      })),
      state: stateMap,
      signals: raw.signals.map((s) => ({
        id: s.id,
        name: s.signalName,
        payloadJson: s.payloadText,
        receivedAt: s.receivedAt,
        consumedAt: s.consumedAt,
      })),
      children: raw.children.map((c) => ({
        runId: c.id,
        flowName: c.workflowName,
        flowVersion: c.workflowVersion,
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
        ownerNode: null,
        leaseUntil: null,
        leaseActive: !p.paused,
        consecutiveErrors: p.failures,
        lastError: p.lastError,
        nextPollAt: p.lastPolledAt,
        itemsProcessed: p.itemsIngested,
        updatedAt: p.lastMovedAt ?? p.lastPolledAt,
      })),
      replays: raw.replays.map((r, i) => ({
        id: i + 1,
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
