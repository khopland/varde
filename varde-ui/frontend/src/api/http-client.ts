import type {
  AdminAction,
  BatchSummary,
  AttemptSummary,
  BulkAction,
  BulkPreview,
  Capabilities,
  DeadLetterGroup,
  DecodeCheck,
  Diagnosis,
  FeedDetail,
  FeedPeekPage,
  FeedSummary,
  FlowAction,
  FlowForkPreview,
  FlowForkResult,
  FlowPatchResult,
  FlowReplay,
  FlowRunDetail,
  FlowSignalDelivery,
  FlowSignalRequest,
  FlowSnapshot,
  FlowRunSummary,
  FlowTimeTravelRequest,
  FlowWorkflowCounts,
  IndexStats,
  LogLine,
  NodeSummary,
  Overview,
  PatchPreview,
  ConcurrencyEntry,
  RateLimitEntry,
  ReproExport,
  ReviveResult,
  ScheduleSummary,
  SnapshotPoint,
  TaskDetail,
  TaskReason,
  TaskSummary,
} from './types';
import { ApiError, getBasePath, getXsrfCookie, mapBackendState, rateToPermitsPerMs, resolveBulkTarget, toQueueStateParam } from './shared';

/** The server outcomes (`VardeAdmin.Outcome`) each finished dashboard state stands for. */
const OUTCOMES_BY_STATE = {
  DONE: ['SUCCEEDED', 'FILTERED'],
  CANCELED: ['CANCELLED', 'EXPIRED', 'DISCARDED'],
} as const;

/** The dashboard's API over HTTP, adapting the server's JSON to the shapes the pages use. */
async function request<T>(path: string, method: 'GET' | 'POST' = 'GET', body?: string): Promise<T> {
  const headers: Record<string, string> = {
    Accept: 'application/json',
  };
  if (method === 'POST') {
    headers['X-Varde-Csrf'] = '1';
    const xsrf = getXsrfCookie();
    if (xsrf) {
      headers['X-XSRF-TOKEN'] = xsrf;
    }
  }
  if (body !== undefined) {
    headers['Content-Type'] = 'text/plain; charset=utf-8';
  }
  const url = `${getBasePath()}${path}`;
  const init: RequestInit =
    body === undefined
      ? { method, headers, credentials: 'same-origin' }
      : { method, headers, body, credentials: 'same-origin' };
  const response = await fetch(url, init);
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

interface RawFlowRun {
  id: string;
  workflow: string;
  businessKey?: string | null;
  revision?: number;
  version: number;
  generation?: number;
  failedActivations?: number;
  cancelRequested?: boolean;
  status: string;
  error: unknown;
  parentRunId: string | null;
  createdAt: string;
  updatedAt: string;
  finishedAt: string | null;
}

function adaptFlowRun(
  r: RawFlowRun,
  inputJson: string | null = null,
  outputJson: string | null = null,
): FlowRunSummary {
  return {
    runId: r.id,
    flowName: r.workflow,
    flowVersion: r.version,
    revision: r.revision,
    businessKey: r.businessKey ?? null,
    generation: r.generation ?? 0,
    failedActivations: r.failedActivations ?? 0,
    cancelRequested: Boolean(r.cancelRequested),
    state: r.status,
    inputJson,
    outputJson,
    error: r.error ? JSON.stringify(r.error) : null,
    parentRunId: r.parentRunId,
    rootRunId: r.parentRunId ?? r.id,
    createdAt: r.createdAt,
    updatedAt: r.updatedAt,
    completedAt: r.finishedAt,
  };
}

/** The path of a feed action, or of that action on one partition when `partition` is given. */
function feedPath(name: string, action: string, partition?: string): string {
  const feed = `/api/feeds/${encodeURIComponent(name)}`;
  return partition ? `${feed}/partitions/${encodeURIComponent(partition)}/${action}` : `${feed}/${action}`;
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
    priority: 0,
    identifier: r.identifier || null,
    runAt: r.createdAt,
    lockedBy: null,
    createdAt: r.createdAt,
    updatedAt: r.completedAt ?? r.createdAt,
    parentId: r.parentId,
    rootId: r.rootId,
    lastError: r.lastError,
  };
}

export const httpClient = {
  capabilities: async (): Promise<Capabilities> => {
    const raw = await request<{
      flow: boolean;
      feed: boolean;
      feedAdmin?: boolean;
      recurring: boolean;
      writable: boolean;
      payloads: boolean;
    }>('/api/capabilities');
    return {
      flows: raw.flow,
      feeds: raw.feed,
      feedAdmin: Boolean(raw.feedAdmin),
      schedules: raw.recurring,
      canMutate: raw.writable,
      seesPayloads: raw.payloads,
    };
  },

  overview: async (): Promise<Overview> => {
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
      paused: t.paused,
    }));
    return {
      ready: topics.reduce((a, b) => a + b.ready, 0),
      running: topics.reduce((a, b) => a + b.running, 0),
      retry: topics.reduce((a, b) => a + b.retry, 0),
      suspended: topics.reduce((a, b) => a + b.suspended, 0),
      failed: topics.reduce((a, b) => a + b.failed, 0),
      liveNodes: rawNodes.filter((n) => n.alive).length,
      pausedTopics: topics.filter((t) => t.paused).length,
      topics,
    };
  },

  snapshots: async (topic?: string, _limit = 60): Promise<SnapshotPoint[]> => {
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
      oldestReadyAgeMs: s.oldestReadyAt
        ? Math.max(0, new Date(s.takenAt).getTime() - new Date(s.oldestReadyAt).getTime())
        : 0,
    }));
  },

  nodes: async (): Promise<NodeSummary[]> => {
    const raw = await request<
      Array<{
        id: number;
        name: string;
        alive: boolean;
        startedAt: string;
        heartbeatAt: string;
        topics?: string[];
      }>
    >('/api/nodes');
    return raw.map((n) => ({
      nodeId: n.name || `node-${n.id}`,
      lastSeenAt: n.heartbeatAt,
      startedAt: n.startedAt,
      live: n.alive,
      topics: n.topics ?? [],
    }));
  },

  diagnosis: async (): Promise<Diagnosis> => request<Diagnosis>('/api/diagnose'),

  /** What was done by hand to a task, to a topic, or to anything, latest first. */
  history: async (params: { taskId?: number; topic?: string; before?: number; limit: number }): Promise<AdminAction[]> =>
    request<AdminAction[]>(
      `/api/history${qs({ task: params.taskId, topic: params.topic, before: params.before, limit: params.limit })}`,
    ),

  batches: async (runningOnly = false): Promise<BatchSummary[]> =>
    request<BatchSummary[]>(`/api/batches?running=${runningOnly}&limit=200`),

  batch: async (batchId: number): Promise<BatchSummary> => request<BatchSummary>(`/api/batches/${batchId}`),

  cancelBatch: async (batchId: number): Promise<{ cancelled: boolean }> =>
    request<{ cancelled: boolean }>(`/api/batches/${batchId}/cancel`, 'POST'),

  indexStats: async (): Promise<IndexStats[]> => {
    const raw = await request<
      Array<{ name: string; sizeBytes: number; estimatedBloat: number; valid: boolean }>
    >('/api/index-stats');
    return raw.map((s) => ({
      indexName: s.name,
      indexBytes: s.sizeBytes,
      estimatedBloat: s.estimatedBloat,
      valid: s.valid,
    }));
  },

  tasks: async (params: {
    topic?: string;
    state?: string;
    identifier?: string;
    errorSignature?: string;
    limit?: number;
    after?: number;
  }): Promise<TaskSummary[]> => {
    if (params.identifier) {
      const found = await request<RawTaskSummary[]>(
        `/api/tasks/search${qs({ identifier: params.identifier, limit: params.limit ?? 50 })}`,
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
        >(`/api/topics/${enc}/dead-letters${qs({ limit: perTopicLimit, errorSignature: params.errorSignature })}`);
        for (const d of dls) {
          rows.push({
            id: d.taskId,
            topic: topicName,
            state: 'FAILED',
            attempt: d.failures,
            priority: 0,
            identifier: d.identifier || null,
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
        // Filter on the server: a page of the latest outcomes can be all of another kind
        const pages = await Promise.all(
          OUTCOMES_BY_STATE[params.state].map((outcome) =>
            request<
              Array<{
                taskId: number;
                identifier: string;
                outcome: string;
                failures: number;
                completedAt: string;
                lastError: string | null;
              }>
            >(`/api/topics/${enc}/outcomes${qs({ outcome, limit: perTopicLimit })}`),
          ),
        );
        const outs = pages
          .flat()
          .sort((a, b) => b.completedAt.localeCompare(a.completedAt) || b.taskId - a.taskId)
          .slice(0, perTopicLimit);
        for (const o of outs) {
          const mapped = mapBackendState(o.outcome);
          rows.push({
            id: o.taskId,
            topic: topicName,
            state: mapped,
            attempt: o.failures,
            priority: 0,
            identifier: o.identifier || null,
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
            progressPercent?: number | null;
            progressDetail?: string | null;
            progressAt?: string | null;
          }>
        >(`/api/topics/${enc}/tasks${qs({ state: qState, after: afterParam, limit: perTopicLimit })}`);
        for (const q of queued) {
          rows.push({
            id: q.taskId,
            topic: topicName,
            state: mapBackendState(q.state),
            attempt: q.claims,
            priority: q.priority,
            identifier: q.identifier || null,
            runAt: q.runAt,
            lockedBy: q.node,
            createdAt: q.runAt,
            updatedAt: q.runAt,
            parentId: null,
            rootId: null,
            lastError: null,
            progress:
              q.progressPercent != null && q.progressAt
                ? { percent: q.progressPercent, detail: q.progressDetail ?? null, at: q.progressAt }
                : null,
          });
        }
      }
      return rows;
    });
    return batches.flat().slice(0, limit);
  },

  taskDetail: async (id: number): Promise<TaskDetail> => {
    const raw = await request<{
      summary: RawTaskSummary;
      payload: {
        contentType: string;
        payloadText: string | null;
        payloadTruncated: boolean;
        headers: unknown;
        priority: number | null;
        runAt: string | null;
        lockedBy: string | null;
      } | null;
    }>(`/api/tasks/${id}`);
    const base = adaptTaskSummary(raw.summary);
    return {
      ...base,
      priority: raw.payload?.priority ?? base.priority,
      runAt: raw.payload?.runAt ?? base.runAt,
      lockedBy: raw.payload?.lockedBy ?? base.lockedBy,
      payload: raw.payload?.payloadText ?? null,
      contentType: raw.payload?.contentType ?? null,
      payloadTruncated: raw.payload?.payloadTruncated ?? false,
      headers: raw.payload?.headers != null ? JSON.stringify(raw.payload.headers) : null,
      completedAt: raw.summary.completedAt,
    };
  },

  taskReasons: async (id: number): Promise<TaskReason[]> =>
    (await request<{ reasons: TaskReason[] }>(`/api/tasks/${id}/explain`)).reasons,

  taskRepro: async (id: number): Promise<ReproExport> => {
    return request<ReproExport>(`/api/tasks/${id}/repro`);
  },

  taskAttempts: async (id: number): Promise<AttemptSummary[]> => {
    const raw = await request<
      Array<{
        attempt: number;
        failedAt: string;
        node: string | null;
        kind: string;
        error: string | null;
        trace: string | null;
        logs: LogLine[];
        logsHidden: boolean;
      }>
    >(`/api/tasks/${id}/attempts`);
    return raw.map((a) => ({
      attempt: a.attempt,
      nodeId: a.node ?? 'unknown',
      failedAt: a.failedAt,
      outcome: a.kind,
      error: a.error,
      trace: a.trace,
      logs: a.logs,
      logsHidden: a.logsHidden,
    }));
  },

  taskTree: async (id: number): Promise<TaskSummary[]> => {
    const raw = await request<RawTaskSummary[]>(`/api/tasks/${id}/lineage`);
    return raw.map(adaptTaskSummary);
  },

  retryTask: async (id: number): Promise<{ affected: number }> => {
    const res = await request<{ revived: number }>(`/api/dead-letters/${id}/revive`, 'POST');
    return { affected: res.revived };
  },

  /** Revives a dead letter with an edited payload, stored as `contentType`. */
  reviveWithPayload: async (id: number, payload: string, contentType: string): Promise<{ taskId: number }> =>
    request<{ taskId: number }>(`/api/dead-letters/${id}/revive-with-payload${qs({ contentType })}`, 'POST', payload),

  /** Whether the payloads of a topic's dead letters decode, changing nothing. */
  decodeCheck: async (topic: string, limit = 500, errorSignature?: string): Promise<DecodeCheck[]> =>
    request<DecodeCheck[]>(
      `/api/topics/${encodeURIComponent(topic)}/dead-letters/decode-check${qs({ limit, errorSignature })}`,
    ),

  deadLetterGroups: async (topic: string, limit = 100): Promise<DeadLetterGroup[]> =>
    request<DeadLetterGroup[]>(`/api/topics/${encodeURIComponent(topic)}/dead-letters/groups${qs({ limit })}`),

  previewDeadLetterPatch: async (
    topic: string,
    patchJson: string,
    params?: { errorSignature?: string; limit?: number },
  ): Promise<PatchPreview> =>
    request<PatchPreview>(
      `/api/topics/${encodeURIComponent(topic)}/dead-letters/patch-preview${qs({
        errorSignature: params?.errorSignature,
        limit: params?.limit ?? 200,
      })}`,
      'POST',
      patchJson,
    ),

  reviveDeadLettersWithPatch: async (
    topic: string,
    patchJson: string,
    params?: {
      errorSignature?: string;
      mode?: 'ABORT_BATCH' | 'SKIP_INVALID';
      ratePerSecond?: number;
      burst?: number;
      startAt?: string;
      limit?: number;
    },
  ): Promise<ReviveResult> =>
    request<ReviveResult>(
      `/api/topics/${encodeURIComponent(topic)}/dead-letters/revive-with-patch${qs({
        errorSignature: params?.errorSignature,
        mode: params?.mode ?? 'SKIP_INVALID',
        ratePerSecond: params?.ratePerSecond,
        burst: params?.burst,
        startAt: params?.startAt,
        limit: params?.limit ?? 200,
      })}`,
      'POST',
      patchJson,
    ),

  discardTask: async (id: number): Promise<{ affected: number }> => {
    const res = await request<{ discarded: number }>(`/api/dead-letters/${id}/discard`, 'POST');
    return { affected: res.discarded };
  },

  cancelTask: async (id: number): Promise<{ affected: number }> => {
    const res = await request<{ cancelled: number }>(`/api/tasks/${id}/cancel`, 'POST');
    return { affected: res.cancelled };
  },

  runNowTask: async (id: number): Promise<{ affected: number }> => {
    const res = await request<{ promoted: number }>(`/api/tasks/${id}/run-now`, 'POST');
    return { affected: res.promoted };
  },

  suspendTask: async (id: number, reason?: string): Promise<{ affected: number }> => {
    const res = await request<{ suspended: number }>(
      `/api/tasks/${id}/suspend${qs({ reason: reason?.trim() })}`,
      'POST',
    );
    return { affected: res.suspended };
  },

  resumeTask: async (id: number): Promise<{ affected: number }> => {
    const res = await request<{ resumed: number }>(`/api/tasks/${id}/resume`, 'POST');
    return { affected: res.resumed };
  },

  pauseTopic: async (topic: string): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/pause`, 'POST');
    return { ok: true };
  },

  resumeTopic: async (topic: string): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/resume`, 'POST');
    return { ok: true };
  },

  deleteTopic: async (topic: string): Promise<{ deleted: boolean; outcomes: number }> => {
    return request<{ deleted: boolean; outcomes: number }>(
      `/api/topics/${encodeURIComponent(topic)}/delete`,
      'POST',
    );
  },

  rateLimits: async (): Promise<RateLimitEntry[]> => {
    const raw = await request<
      Array<{ topic: string; permits: number; perMs: number; burst: number; updatedAt: string }>
    >('/api/rate-limits');
    return raw.map((r) => ({
      topic: r.topic,
      ratePerSec: r.perMs > 0 ? Number(((r.permits * 1000) / r.perMs).toFixed(2)) : r.permits,
      burst: r.burst,
      refilledAt: r.updatedAt,
    }));
  },

  setRateLimit: async (topic: string, ratePerSec: number, burst: number): Promise<{ ok: boolean }> => {
    const { permits, perMs } = rateToPermitsPerMs(ratePerSec);
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit${qs({ permits, perMs, burst })}`, 'POST');
    return { ok: true };
  },

  clearRateLimit: async (topic: string): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/rate-limit/clear`, 'POST');
    return { ok: true };
  },

  concurrencies: (): Promise<ConcurrencyEntry[]> => request<ConcurrencyEntry[]>('/api/concurrencies'),

  setConcurrency: async (topic: string, perNode?: number, cluster?: number): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/concurrency${qs({ perNode, cluster })}`, 'POST');
    return { ok: true };
  },

  clearConcurrency: async (topic: string): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/concurrency/clear`, 'POST');
    return { ok: true };
  },

  bulkPreview: async (
    action: BulkAction,
    params: { topic?: string; state?: string; errorSignature?: string; limit?: number },
  ): Promise<BulkPreview> => {
    const target = resolveBulkTarget(action, params.state);
    if (!target || !params.topic) return { count: 0, ids: [] };
    const raw = await request<{ count: number; samples: RawTaskSummary[] }>(
      `/api/topics/${encodeURIComponent(params.topic)}/preview${qs({
        scope: target.scope,
        state: target.queueState,
        errorSignature: target.scope === 'DEAD_LETTER' ? params.errorSignature : undefined,
        limit: params.limit ?? 20,
      })}`,
    );
    return { count: raw.count, ids: raw.samples.map((s) => s.taskId) };
  },

  bulkAction: async (
    action: BulkAction,
    params: { topic?: string; state?: string; errorSignature?: string; ratePerSecond?: number; burst?: number; limit?: number },
  ): Promise<{ affected: number }> => {
    const target = resolveBulkTarget(action, params.state);
    if (!target) {
      throw new ApiError(400, `Bulk ${action} is not supported for state ${params.state}`);
    }
    if (!params.topic) throw new ApiError(400, 'Select a topic before running bulk actions');
    const enc = encodeURIComponent(params.topic);
    const batchSize = Math.min(params.limit ?? 500, 500);
    const maxBatches = 20;
    let total = 0;
    let nextStartAt: string | undefined;

    for (let i = 0; i < maxBatches; i++) {
      let step = 0;
      if (action === 'retry') {
        const res = await request<{ revived: number; nextRunAt?: string }>(
          `/api/topics/${enc}/dead-letters/revive${qs({
            limit: batchSize,
            errorSignature: params.errorSignature,
            ratePerSecond: params.ratePerSecond,
            burst: params.burst,
            startAt: nextStartAt,
          })}`,
          'POST',
        );
        step = res.revived;
        if (res.nextRunAt) {
          nextStartAt = res.nextRunAt;
        }
      } else if (action === 'delete') {
        const res = await request<{ discarded: number }>(
          `/api/topics/${enc}/dead-letters/discard${qs({
            limit: batchSize,
            errorSignature: params.errorSignature,
          })}`,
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
    return request<FlowWorkflowCounts[]>('/api/flows/counts');
  },

  flows: async (params: {
    flowName?: string;
    state?: string;
    businessKey?: string;
    limit?: number;
  }): Promise<FlowRunSummary[]> => {
    const raw = await request<RawFlowRun[]>(
      `/api/flows/runs${qs({
        workflow: params.flowName,
        status: params.state,
        businessKey: params.businessKey,
        limit: params.limit ?? 50,
      })}`,
    );
    return raw.map((r) => adaptFlowRun(r));
  },

  flowDetail: async (runId: string): Promise<FlowRunDetail> => {
    const raw = await request<{
      run: RawFlowRun;
      inputText: string | null;
      outputText: string | null;
      journal: Array<{
        stepPath: string;
        branchPath: string;
        kind: string;
        name: string;
        status: string;
        durationMs: number;
        payloadText: string | null;
        createdAt: string;
        source?: string | null;
      }>;
      state: Array<{ key: string; payloadText: string | null }>;
      signals: Array<{
        id: number;
        name: string;
        dedupKey: string | null;
        payloadText: string | null;
        receivedAt: string;
        consumedAt: string | null;
        consumedStepPath: string | null;
      }>;
      children: RawFlowRun[];
      signalNames?: string[];
      replay?: FlowReplay | null;
    }>(`/api/flows/runs/${encodeURIComponent(runId)}`);
    const stateMap: Record<string, string> = {};
    for (const s of raw.state) {
      stateMap[s.key] = s.payloadText ?? '';
    }
    return {
      run: adaptFlowRun(raw.run, raw.inputText, raw.outputText),
      events: raw.journal.map(({ name, payloadText, ...e }, i) => ({
        ...e,
        seq: i + 1,
        stepName: name,
        payloadJson: payloadText,
      })),
      state: stateMap,
      signals: raw.signals.map(({ payloadText, ...s }) => ({ ...s, payloadJson: payloadText })),
      children: raw.children.map((c) => adaptFlowRun(c)),
      signalNames: raw.signalNames ?? [],
      replay: raw.replay ?? null,
    };
  },

  flowResetToStep: async (runId: string, stepPath: string): Promise<{ updated: boolean }> => {
    return request<{ updated: boolean }>(
      `/api/flows/runs/${encodeURIComponent(runId)}/reset${qs({ step: stepPath })}`,
      'POST',
    );
  },

  flowSignal: async (runId: string, signal: FlowSignalRequest): Promise<{ delivery: FlowSignalDelivery }> => {
    return request<{ delivery: FlowSignalDelivery }>(
      `/api/flows/runs/${encodeURIComponent(runId)}/signal${qs({
        name: signal.name.trim(),
        dedupKey: signal.dedupKey?.trim() || undefined,
      })}`,
      'POST',
      signal.payloadJson.trim(),
    );
  },

  flowSnapshot: async (runId: string): Promise<FlowSnapshot> => {
    return request<FlowSnapshot>(`/api/flows/runs/${encodeURIComponent(runId)}/snapshot`);
  },

  flowRepro: async (runId: string): Promise<ReproExport> => {
    return request<ReproExport>(`/api/flows/runs/${encodeURIComponent(runId)}/repro`);
  },

  flowForkPreview: async (runId: string, body: FlowTimeTravelRequest): Promise<FlowForkPreview> => {
    return request<FlowForkPreview>(
      `/api/flows/runs/${encodeURIComponent(runId)}/fork/preview`,
      'POST',
      JSON.stringify(body),
    );
  },

  flowFork: async (runId: string, body: FlowTimeTravelRequest): Promise<FlowForkResult> => {
    return request<FlowForkResult>(
      `/api/flows/runs/${encodeURIComponent(runId)}/fork`,
      'POST',
      JSON.stringify(body),
    );
  },

  flowPatchResume: async (runId: string, body: FlowTimeTravelRequest): Promise<FlowPatchResult> => {
    return request<FlowPatchResult>(
      `/api/flows/runs/${encodeURIComponent(runId)}/patch-resume`,
      'POST',
      JSON.stringify(body),
    );
  },

  flowAction: async (runId: string, action: FlowAction, reason?: string): Promise<{ updated: boolean }> => {
    return request<{ updated: boolean }>(
      `/api/flows/runs/${encodeURIComponent(runId)}/${action}${qs({ reason: reason?.trim() || undefined })}`,
      'POST',
    );
  },

  feeds: async (): Promise<FeedSummary[]> => {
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
      lastUpdatedAt: f.updatedAt,
    }));
  },

  feedDetail: async (name: string): Promise<FeedDetail> => {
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
        createdAt: r.createdAt,
        completedAt: r.finishedAt,
      })),
      history: raw.history.map((h) => ({
        id: h.id,
        feedName: raw.summary.feedName,
        partitionKey: h.partitionName ?? 'feed',
        cursor: h.detail ? `${h.action}: ${h.detail}` : h.action,
        recordedAt: h.occurredAt,
      })),
    };
  },

  pauseFeed: async (name: string): Promise<{ ok: boolean }> => {
    await request(feedPath(name, 'pause'), 'POST');
    return { ok: true };
  },

  resumeFeed: async (name: string): Promise<{ ok: boolean }> => {
    await request(feedPath(name, 'resume'), 'POST');
    return { ok: true };
  },

  pauseFeedPartition: async (name: string, partition: string): Promise<{ ok: boolean }> => {
    await request(
      feedPath(name, 'pause', partition),
      'POST',
    );
    return { ok: true };
  },

  resumeFeedPartition: async (name: string, partition: string): Promise<{ ok: boolean }> => {
    await request(
      feedPath(name, 'resume', partition),
      'POST',
    );
    return { ok: true };
  },

  pollFeedNow: async (name: string, partition?: string): Promise<{ triggered: boolean }> => {
    const path = feedPath(name, 'poll-now', partition);
    return request<{ triggered: boolean }>(path, 'POST');
  },

  resetFeed: async (name: string, partition?: string): Promise<{ reset: boolean }> => {
    const path = feedPath(name, 'reset', partition);
    return request<{ reset: boolean }>(path, 'POST');
  },

  completeFeed: async (name: string, partition?: string): Promise<{ completed: boolean }> => {
    const path = feedPath(name, 'complete', partition);
    return request<{ completed: boolean }>(path, 'POST');
  },

  skipFailingFeed: async (name: string, count = 1): Promise<{ skipped: number }> => {
    return request<{ skipped: number }>(
      `${feedPath(name, 'skip-failing')}${qs({ count })}`,
      'POST',
    );
  },

  clearFeedDedup: async (name: string, partition?: string): Promise<{ cleared: number }> => {
    const path = feedPath(name, 'dedup/clear', partition);
    return request<{ cleared: number }>(path, 'POST');
  },

  seekFeedPartition: async (
    name: string,
    partition: string,
    target: { cursor?: string; time?: string; position?: 'beginning' | 'latest' },
  ): Promise<{ sought: boolean }> => {
    return request<{ sought: boolean }>(
      `${feedPath(name, 'seek', partition)}${qs({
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
    return request<{ replayId: string }>(
      `${feedPath(name, 'replays')}${qs({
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
    return request<{ cancelled: boolean }>(
      feedPath(name, `replays/${encodeURIComponent(replayId)}/cancel`),
      'POST',
    );
  },

  peekFeedPartition: async (
    name: string,
    partition: string,
    params: { from?: 'current' | 'beginning' | 'latest'; cursor?: string; backward?: boolean; limit?: number } = {},
  ): Promise<FeedPeekPage> => {
    return request<FeedPeekPage>(
      `${feedPath(name, 'peek', partition)}${qs({
        from: params.cursor ? undefined : params.from ?? 'current',
        cursor: params.cursor?.trim() || undefined,
        backward: params.backward ? 'true' : undefined,
        limit: params.limit ?? 20,
      })}`,
    );
  },

  schedules: async (): Promise<ScheduleSummary[]> => {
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
      paused: s.paused,
      nextRunAt: s.nextFireAt,
      lastRunAt: s.lastFiredAt,
      updatedAt: s.updatedAt,
    }));
  },

  pauseSchedule: async (name: string): Promise<{ ok: boolean }> => {
    await request(`/api/schedules/${encodeURIComponent(name)}/pause`, 'POST');
    return { ok: true };
  },

  resumeSchedule: async (name: string): Promise<{ ok: boolean }> => {
    await request(`/api/schedules/${encodeURIComponent(name)}/resume`, 'POST');
    return { ok: true };
  },

  runScheduleNow: (name: string): Promise<{ fired: boolean }> =>
    request<{ fired: boolean }>(`/api/schedules/${encodeURIComponent(name)}/run-now`, 'POST'),
};

export type ApiClient = typeof httpClient;
