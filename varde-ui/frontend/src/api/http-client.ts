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
  IndexStats,
  NodeSummary,
  Overview,
  ConcurrencyEntry,
  ConcurrencyUpdate,
  RateLimitEntry,
  QueueSample,
  ScheduleSummary,
  TaskDetail,
  TaskReason,
  TaskSummary,
} from './types';
import {
  ApiError,
  getBasePath,
  getCsrfToken,
  getMetaCsrfToken,
  mapBackendState,
  QUEUE_STATES,
  rateToPermitsPerMs,
  resolveBulkTarget,
  toQueueStateParam,
} from './shared';

/** The most that the server lists in one answer. */
const MOST_ROWS = 500;

/** The server outcomes (`VardeAdmin.Outcome`) each finished dashboard state stands for. */
const OUTCOMES_BY_STATE = {
  DONE: ['SUCCEEDED', 'FILTERED'],
  CANCELED: ['CANCELLED', 'EXPIRED', 'DISCARDED'],
} as const;

const VARDE_FORBIDDEN_ERRORS = new Set(['forbidden', 'forbidden_origin', 'missing_csrf_header']);

/** Remembers when a CookieCsrfTokenRepository uses the default XOR handler (accepting the meta token, not the raw cookie). */
let preferMetaCsrf = false;

/** @internal test hook */
export function resetCsrfPreference(): void {
  preferMetaCsrf = false;
}

/** The dashboard's API over HTTP, adapting the server's JSON to the shapes the pages use. */
async function request<T>(path: string, method: 'GET' | 'POST' = 'GET', body?: string): Promise<T> {
  const url = `${getBasePath()}${path}`;
  const send = async (csrfOverride?: { header: string; token: string } | null) => {
    const headers: Record<string, string> = {
      Accept: 'application/json',
    };
    if (method === 'POST') {
      headers['X-Varde-Csrf'] = '1';
      const csrf = csrfOverride !== undefined ? csrfOverride : getCsrfToken(preferMetaCsrf);
      if (csrf) {
        headers[csrf.header] = csrf.token;
      }
    }
    if (body !== undefined) {
      headers['Content-Type'] = 'text/plain; charset=utf-8';
    }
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
    return { response, parsed };
  };

  const initialCsrf = method === 'POST' ? getCsrfToken(preferMetaCsrf) : null;
  let { response, parsed } = await send(initialCsrf);

  // If Spring Security rejected a raw XSRF-TOKEN cookie (non-SPA CookieCsrfTokenRepository with default XOR handler),
  // retry once with the XOR-masked <meta name="_csrf"> token before surfacing 403.
  if (method === 'POST' && response.status === 403 && !preferMetaCsrf) {
    const errCode =
      typeof parsed === 'object' && parsed !== null && 'error' in parsed && typeof (parsed as { error: unknown }).error === 'string'
        ? (parsed as { error: string }).error
        : null;
    const meta = getMetaCsrfToken();
    if (meta && (!errCode || !VARDE_FORBIDDEN_ERRORS.has(errCode)) && initialCsrf?.token !== meta.token) {
      const retried = await send(meta);
      if (retried.response.ok) {
        preferMetaCsrf = true;
      }
      response = retried.response;
      parsed = retried.parsed;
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
      recurring: boolean;
      writable: boolean;
      payloads: boolean;
    }>('/api/capabilities');
    return {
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

  /** All topics together, as they are now. */
  queueSample: async (): Promise<QueueSample> => {
    const topics = await request<Array<{ ready: number; oldestReadyAt: string | null; takenAt: string }>>('/api/snapshots');
    const ages = topics.map((t) => (t.oldestReadyAt ? Date.parse(t.takenAt) - Date.parse(t.oldestReadyAt) : 0));
    return {
      at: topics[0]?.takenAt ?? new Date().toISOString(),
      ready: topics.reduce((sum, t) => sum + t.ready, 0),
      oldestReadyAgeMs: Math.max(0, ...ages),
    };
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
        `/api/tasks/search${qs({ identifier: params.identifier, limit: MOST_ROWS })}`,
      );
      return found
        .map(adaptTaskSummary)
        .filter((t) => (!params.topic || t.topic === params.topic) && (!params.state || t.state === params.state))
        .slice(0, params.limit ?? 50);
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
    const afterParam = params.topic && params.after && params.after > 0 ? params.after : undefined;

    const batches = await mapWithConcurrency(topicsToQuery, 6, async (topicName) => {
      const enc = encodeURIComponent(topicName);
      const rows: TaskSummary[] = [];
      if (params.state === 'FAILED') {
        const dls = await request<
          Array<{ taskId: number; identifier: string; failures: number; deadAt: string; lastError: string | null }>
        >(`/api/topics/${enc}/dead-letters${qs({ limit, errorSignature: params.errorSignature })}`);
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
            >(`/api/topics/${enc}/outcomes${qs({ outcome, limit })}`),
          ),
        );
        const outs = pages
          .flat()
          .sort((a, b) => b.completedAt.localeCompare(a.completedAt) || b.taskId - a.taskId)
          .slice(0, limit);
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
        >(`/api/topics/${enc}/tasks${qs({ state: qState, after: afterParam, limit })}`);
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
    if (params.topic) return batches[0];
    // In the order that the server gives for one topic: what ended last comes first, and what is queued goes by its id
    const ended = Boolean(params.state) && !QUEUE_STATES.includes(params.state!);
    return batches
      .flat()
      .sort((a, b) => (ended ? Date.parse(b.updatedAt) - Date.parse(a.updatedAt) || b.id - a.id : a.id - b.id))
      .slice(0, limit);
  },

  taskDetail: async (id: number): Promise<TaskDetail> => {
    const raw = await request<{
      summary: RawTaskSummary;
      payload: {
        contentType: string;
        payloadText: string | null;
        payloadTruncated: boolean;
        payloadBinary: boolean;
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
      payloadBinary: raw.payload?.payloadBinary ?? false,
      headers: raw.payload?.headers != null ? JSON.stringify(raw.payload.headers) : null,
      completedAt: raw.summary.completedAt,
    };
  },

  taskReasons: async (id: number): Promise<TaskReason[]> =>
    (await request<{ reasons: TaskReason[] }>(`/api/tasks/${id}/explain`)).reasons,

  taskAttempts: async (id: number): Promise<AttemptSummary[]> => {
    const raw = await request<
      Array<{
        attempt: number;
        failedAt: string;
        node: string | null;
        kind: string;
        error: string | null;
        trace: string | null;
      }>
    >(`/api/tasks/${id}/attempts`);
    return raw.map((a) => ({
      attempt: a.attempt,
      nodeId: a.node ?? 'unknown',
      failedAt: a.failedAt,
      outcome: a.kind,
      error: a.error,
      trace: a.trace,
    }));
  },

  taskTree: async (id: number): Promise<TaskSummary[]> => {
    const raw = await request<RawTaskSummary[]>(`/api/tasks/${id}/lineage`);
    return raw.map(adaptTaskSummary);
  },

  exportTask: async (id: number): Promise<string> => {
    const response = await fetch(`${getBasePath()}/api/tasks/${id}/export`, {
      method: 'GET',
      headers: { Accept: 'application/json' },
      credentials: 'same-origin',
    });
    const text = await response.text();
    if (!response.ok) {
      let errMsg = `HTTP ${response.status}`;
      try {
        const parsed = JSON.parse(text) as { error?: unknown };
        if (typeof parsed.error === 'string') errMsg = parsed.error;
      } catch {
        // leave default error message
      }
      throw new ApiError(response.status, errMsg);
    }
    return text;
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
      ratePerSec: r.perMs > 0 ? (r.permits * 1000) / r.perMs : r.permits,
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

  setConcurrency: async (topic: string, update: ConcurrencyUpdate): Promise<{ ok: boolean }> => {
    await request(
      `/api/topics/${encodeURIComponent(topic)}/concurrency${qs({
        perNode: update.perNode ?? undefined,
        globalMax: update.globalMax ?? undefined,
        batchSize: update.batchSize ?? undefined,
      })}`,
      'POST',
    );
    return { ok: true };
  },

  clearConcurrency: async (topic: string): Promise<{ ok: boolean }> => {
    await request(`/api/topics/${encodeURIComponent(topic)}/concurrency/clear`, 'POST');
    return { ok: true };
  },

  bulkPreview: async (
    action: BulkAction,
    params: { topic?: string; state?: string; identifier?: string; errorSignature?: string; limit?: number },
  ): Promise<BulkPreview> => {
    const target = resolveBulkTarget(action, params.state);
    if (!target || !params.topic) return { count: 0, ids: [] };
    const raw = await request<{ count: number; samples: RawTaskSummary[] }>(
      `/api/topics/${encodeURIComponent(params.topic)}/preview${qs({
        scope: target.scope,
        state: target.queueState,
        identifier: params.identifier,
        errorSignature: target.scope === 'DEAD_LETTER' ? params.errorSignature : undefined,
        limit: params.limit ?? 20,
      })}`,
    );
    return { count: raw.count, ids: raw.samples.map((s) => s.taskId) };
  },

  bulkAction: async (
    action: BulkAction,
    params: {
      topic?: string;
      state?: string;
      identifier?: string;
      errorSignature?: string;
      ratePerSecond?: number;
      burst?: number;
      limit?: number;
    },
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
            identifier: params.identifier,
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
            identifier: params.identifier,
            errorSignature: params.errorSignature,
          })}`,
          'POST',
        );
        step = res.discarded;
      } else if (action === 'suspend') {
        const res = await request<{ suspended: number }>(
          `/api/topics/${enc}/tasks/suspend${qs({ state: target.queueState, identifier: params.identifier, limit: batchSize })}`,
          'POST',
        );
        step = res.suspended;
      } else if (action === 'resume') {
        const res = await request<{ resumed: number }>(
          `/api/topics/${enc}/tasks/resume${qs({ state: target.queueState, identifier: params.identifier, limit: batchSize })}`,
          'POST',
        );
        step = res.resumed;
      } else {
        const res = await request<{ cancelled: number }>(
          `/api/topics/${enc}/tasks/cancel${qs({ state: target.queueState, identifier: params.identifier, limit: batchSize })}`,
          'POST',
        );
        step = res.cancelled;
      }
      total += step;
      if (step < batchSize) break;
    }
    return { affected: total };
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
