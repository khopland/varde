import { afterEach, describe, expect, it, vi } from 'vitest';
import { api, mapBackendState, rateToPermitsPerMs, resolveBulkTarget, toQueueStateParam } from './client';
import { resetCsrfPreference } from './http-client';
import { concurrencyText } from '@/components/varde/ConcurrencyDialog';
import { countProblems } from '@/lib/use-diagnosis';

describe('resolveBulkTarget', () => {
  it('routes retry and delete to DEAD_LETTER only for All or FAILED', () => {
    expect(resolveBulkTarget('retry', undefined)).toEqual({ scope: 'DEAD_LETTER' });
    expect(resolveBulkTarget('retry', 'FAILED')).toEqual({ scope: 'DEAD_LETTER' });
    expect(resolveBulkTarget('delete', 'FAILED')).toEqual({ scope: 'DEAD_LETTER' });
    expect(resolveBulkTarget('retry', 'READY')).toBeNull();
    expect(resolveBulkTarget('delete', 'RUNNING')).toBeNull();
  });

  it('routes cancel to QUEUE with mapped queue state and rejects terminal states', () => {
    expect(resolveBulkTarget('cancel', undefined)).toEqual({ scope: 'QUEUE', queueState: undefined });
    expect(resolveBulkTarget('cancel', 'READY')).toEqual({ scope: 'QUEUE', queueState: 'READY' });
    expect(resolveBulkTarget('cancel', 'RUNNING')).toEqual({ scope: 'QUEUE', queueState: 'ACTIVE' });
    expect(resolveBulkTarget('cancel', 'RETRY')).toEqual({ scope: 'QUEUE', queueState: 'SCHEDULED' });
    expect(resolveBulkTarget('cancel', 'SUSPENDED')).toEqual({ scope: 'QUEUE', queueState: 'SUSPENDED' });
    expect(resolveBulkTarget('cancel', 'FAILED')).toBeNull();
    expect(resolveBulkTarget('cancel', 'DONE')).toBeNull();
  });
});

describe('suspended tasks', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('maps SUSPENDED to its own state instead of READY, and back to the queue state', () => {
    expect(mapBackendState('SUSPENDED')).toBe('SUSPENDED');
    expect(mapBackendState('suspended')).toBe('SUSPENDED');
    expect(mapBackendState('READY')).toBe('READY');
    expect(toQueueStateParam('SUSPENDED')).toBe('SUSPENDED');
  });

  it('suspends only waiting tasks and resumes only suspended ones in bulk', () => {
    expect(resolveBulkTarget('suspend', undefined)).toEqual({ scope: 'QUEUE', queueState: undefined });
    expect(resolveBulkTarget('suspend', 'READY')).toEqual({ scope: 'QUEUE', queueState: 'READY' });
    expect(resolveBulkTarget('suspend', 'RETRY')).toEqual({ scope: 'QUEUE', queueState: 'SCHEDULED' });
    expect(resolveBulkTarget('suspend', 'RUNNING')).toBeNull();
    expect(resolveBulkTarget('suspend', 'SUSPENDED')).toBeNull();
    expect(resolveBulkTarget('resume', undefined)).toEqual({ scope: 'QUEUE', queueState: 'SUSPENDED' });
    expect(resolveBulkTarget('resume', 'SUSPENDED')).toEqual({ scope: 'QUEUE', queueState: 'SUSPENDED' });
    expect(resolveBulkTarget('resume', 'READY')).toBeNull();
  });

  it('posts single and bulk suspend and resume to the server', async () => {
    const calls: Array<{ url: string; method: string; csrf: string | null }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init: RequestInit) => {
        const headers = init.headers as Record<string, string>;
        calls.push({ url, method: String(init.method), csrf: headers['X-Varde-Csrf'] ?? null });
        const body = url.includes('/suspend') ? { suspended: 1 } : { resumed: 1 };
        return new Response(JSON.stringify(body), { status: 200 });
      }),
    );

    expect(await api.suspendTask(7, ' needs approval ')).toEqual({ affected: 1 });
    expect(await api.resumeTask(7)).toEqual({ affected: 1 });
    expect(await api.bulkAction('suspend', { topic: 'a b', state: 'READY', limit: 10 })).toEqual({ affected: 1 });
    expect(await api.bulkAction('resume', { topic: 'a b', limit: 10 })).toEqual({ affected: 1 });

    expect(calls.map((c) => c.url)).toEqual([
      '/api/tasks/7/suspend?reason=needs+approval',
      '/api/tasks/7/resume',
      '/api/topics/a%20b/tasks/suspend?state=READY&limit=10',
      '/api/topics/a%20b/tasks/resume?state=SUSPENDED&limit=10',
    ]);
    expect(calls.every((c) => c.method === 'POST' && c.csrf === '1')).toBe(true);
  });

  it('counts suspended tasks in the overview', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const body = url === '/api/topics'
          ? [
              { name: 'a', ordering: 'FIFO', ready: 1, active: 0, scheduled: 0, suspended: 2, deadLetter: 0, paused: false },
              { name: 'b', ordering: 'FIFO', ready: 0, active: 0, scheduled: 0, suspended: 3, deadLetter: 0, paused: false },
            ]
          : [{ alive: true }];
        return new Response(JSON.stringify(body), { status: 200 });
      }),
    );

    const overview = await api.overview();
    expect(overview.suspended).toBe(5);
    expect(overview.topics.map((t) => t.suspended)).toEqual([2, 3]);
  });
});

describe('index stats', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('shows the bloat that the server estimates', async () => {
    const stats = [{ name: 'run_queue_pkey', sizeBytes: 81_920, estimatedBloat: 0.25, valid: true }];
    vi.stubGlobal('fetch', vi.fn(async () => new Response(JSON.stringify(stats), { status: 200 })));

    expect(await api.indexStats()).toEqual([
      { indexName: 'run_queue_pkey', indexBytes: 81_920, estimatedBloat: 0.25, valid: true },
    ]);
  });
});

describe('finished tasks', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('asks the server for the outcomes of the chosen state instead of filtering a page of all outcomes', async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        urls.push(url);
        const outcome = new URL(url, 'http://dashboard').searchParams.get('outcome');
        const rows: Record<string, unknown[]> = {
          CANCELLED: [
            { taskId: 3, identifier: 'c', outcome: 'CANCELLED', failures: 0, completedAt: '2026-01-01T00:00:03Z', lastError: null },
          ],
          EXPIRED: [
            { taskId: 1, identifier: 'e', outcome: 'EXPIRED', failures: 0, completedAt: '2026-01-01T00:00:01Z', lastError: null },
          ],
          DISCARDED: [],
        };
        return new Response(JSON.stringify(outcome ? (rows[outcome] ?? []) : []), { status: 200 });
      }),
    );

    const canceled = await api.tasks({ topic: 'a b', state: 'CANCELED', limit: 10 });

    expect(urls.sort()).toEqual([
      '/api/topics/a%20b/outcomes?outcome=CANCELLED&limit=10',
      '/api/topics/a%20b/outcomes?outcome=DISCARDED&limit=10',
      '/api/topics/a%20b/outcomes?outcome=EXPIRED&limit=10',
    ]);
    expect(canceled.map((t) => [t.id, t.state])).toEqual([
      [3, 'CANCELED'],
      [1, 'CANCELED'],
    ]);

    urls.length = 0;
    await api.tasks({ topic: 'a', state: 'DONE', limit: 5 });
    expect(urls.sort()).toEqual([
      '/api/topics/a/outcomes?outcome=FILTERED&limit=5',
      '/api/topics/a/outcomes?outcome=SUCCEEDED&limit=5',
    ]);
  });
});

describe('tasks of all topics', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  const answer = (bodies: Record<string, unknown>) => {
    const urls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        urls.push(url);
        return new Response(JSON.stringify(bodies[url.split('?')[0]]), { status: 200 });
      }),
    );
    return urls;
  };

  it('lists the latest dead letters first, whichever topic they are of', async () => {
    const dead = (taskId: number, topic: string, completedAt: string) => ({
      taskId, topic, outcome: 'DEAD_LETTER', identifier: 'x', failures: 1, completedAt, lastError: 'e',
    });
    const urls = answer({
      '/api/finished': [dead(3, 'b', '2026-01-01T00:00:03.5Z'), dead(2, 'a', '2026-01-01T00:00:02Z')],
    });

    const failed = await api.tasks({ state: 'FAILED', limit: 2 });

    expect(failed.map((t) => [t.id, t.topic, t.state])).toEqual([
      [3, 'b', 'FAILED'],
      [2, 'a', 'FAILED'],
    ]);
    expect(urls).toEqual(['/api/finished?outcome=DEAD_LETTER&limit=2']);
  });

  it('asks once for what is queued or finished, however many topics there are', async () => {
    const queued = {
      topic: 'b', taskId: 7, identifier: 'x', state: 'ACTIVE', priority: 0, claims: 1, failures: 0,
      runAt: '2026-01-01T00:00:00Z', node: 'n1',
    };
    const urls = answer({ '/api/tasks': [queued], '/api/finished': [] });

    expect((await api.tasks({ state: 'RUNNING' })).map((t) => [t.id, t.topic, t.state, t.lockedBy])).toEqual([
      [7, 'b', 'RUNNING', 'n1'],
    ]);
    await api.tasks({});
    await api.tasks({ state: 'DONE' });

    expect(urls.map(decodeURIComponent)).toEqual([
      '/api/tasks?state=ACTIVE&limit=50',
      '/api/tasks?limit=50',
      '/api/finished?outcome=SUCCEEDED,FILTERED&limit=50',
    ]);
  });

  it('finds an identifier in the topic and state that are chosen', async () => {
    const task = (taskId: number, topic: string, state: string) => ({
      taskId, topic, state, identifier: 'x', claims: 0, failures: 0, parentId: null, rootId: null,
      createdAt: '2026-01-01T00:00:00Z', completedAt: null, lastError: null,
    });
    answer({ '/api/tasks/search': [task(1, 'a', 'READY'), task(2, 'a', 'DEAD_LETTER'), task(3, 'b', 'DEAD_LETTER')] });

    expect((await api.tasks({ identifier: 'x' })).map((t) => t.id)).toEqual([1, 2, 3]);
    expect((await api.tasks({ identifier: 'x', topic: 'a', state: 'FAILED' })).map((t) => t.id)).toEqual([2]);
  });

  it('limits a bulk action to the identifier that is typed', async () => {
    const urls = answer({
      '/api/topics/a/preview': { count: 1, samples: [] },
      '/api/topics/a/dead-letters/discard': { discarded: 1 },
      '/api/topics/a/tasks/cancel': { cancelled: 1 },
    });

    await api.bulkPreview('delete', { topic: 'a', identifier: 'x', limit: 5 });
    await api.bulkAction('delete', { topic: 'a', identifier: 'x', limit: 5 });
    await api.bulkAction('cancel', { topic: 'a', identifier: 'x', limit: 5 });

    expect(urls).toEqual([
      '/api/topics/a/preview?scope=DEAD_LETTER&identifier=x&limit=5',
      '/api/topics/a/dead-letters/discard?limit=5&identifier=x',
      '/api/topics/a/tasks/cancel?identifier=x&limit=5',
    ]);
  });

  it('adds up the topics for the trend, and takes the longest wait', async () => {
    const takenAt = '2026-01-01T00:01:00Z';
    answer({
      '/api/snapshots': [
        { topic: 'a', ready: 2, oldestReadyAt: '2026-01-01T00:00:50Z', takenAt },
        { topic: 'b', ready: 3, oldestReadyAt: '2026-01-01T00:00:00Z', takenAt },
        { topic: 'c', ready: 0, oldestReadyAt: null, takenAt },
      ],
    });

    expect(await api.queueSample()).toEqual({ at: takenAt, ready: 5, oldestReadyAgeMs: 60_000 });
  });
});

describe('rateToPermitsPerMs', () => {
  it('preserves integer and fractional rates accurately', () => {
    expect(rateToPermitsPerMs(10)).toEqual({ permits: 10, perMs: 1000 });
    expect(rateToPermitsPerMs(0.5)).toEqual({ permits: 1, perMs: 2000 });
    expect(rateToPermitsPerMs(2.5)).toEqual({ permits: 5, perMs: 2000 });
    expect(rateToPermitsPerMs(0.25)).toEqual({ permits: 1, perMs: 4000 });
  });
});

describe('diagnosis', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('does not count what could not be checked as a problem', async () => {
    const finding = { message: 'm', advice: 'a', topic: null, taskId: null, since: null };
    const body = {
      at: '2026-12-23T12:00:00Z',
      node: 'n',
      findings: [
        { ...finding, problem: 'BACKLOG' },
        { ...finding, problem: 'NOT_CHECKED' },
      ],
    };
    const fetched = vi.fn(async (_url: string) => new Response(JSON.stringify(body), { status: 200 }));
    vi.stubGlobal('fetch', fetched);

    const diagnosis = await api.diagnosis();
    expect(fetched.mock.calls[0][0]).toBe('/api/diagnose');
    expect(diagnosis.findings).toHaveLength(2);
    expect(countProblems(diagnosis)).toBe(1);
    expect(countProblems(undefined)).toBe(0);
  });
});

describe('nodes', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('lists which topics each node runs, and none from a server that does not say', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(
        async () =>
          new Response(
            JSON.stringify([
              { id: 2, name: 'reports-1', alive: true, startedAt: 'a', heartbeatAt: 'b', topics: ['reports.render'] },
              { id: 1, name: '', alive: false, startedAt: 'c', heartbeatAt: 'd' },
            ]),
            { status: 200 },
          ),
      ),
    );

    expect(await api.nodes()).toEqual([
      { nodeId: 'reports-1', lastSeenAt: 'b', startedAt: 'a', live: true, topics: ['reports.render'] },
      { nodeId: 'node-1', lastSeenAt: 'd', startedAt: 'c', live: false, topics: [] },
    ]);
  });
});

describe('embedded base path and XSRF forwarding', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    resetCsrfPreference();
    document.head
      .querySelectorAll('meta[name="varde-base-path"], meta[name="_csrf"], meta[name="_csrf_header"]')
      .forEach((el) => el.remove());
    document.cookie = 'XSRF-TOKEN=; expires=Thu, 01 Jan 1970 00:00:00 GMT; path=/';
  });

  it('prefixes API URLs with varde-base-path and forwards XSRF-TOKEN cookie on POST', async () => {
    const meta = document.createElement('meta');
    meta.name = 'varde-base-path';
    meta.content = '/varde';
    document.head.appendChild(meta);
    document.cookie = 'XSRF-TOKEN=abc-123; path=/';

    const calls: Array<{ url: string; headers: Record<string, string>; credentials: RequestCredentials | undefined }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push({
          url,
          headers: init.headers as Record<string, string>,
          credentials: init.credentials,
        });
        return new Response(JSON.stringify({ resumed: 1 }), { status: 200 });
      }),
    );

    await api.resumeTask(42);

    expect(calls).toEqual([
      {
        url: '/varde/api/tasks/42/resume',
        headers: {
          Accept: 'application/json',
          'X-Varde-Csrf': '1',
          'X-XSRF-TOKEN': 'abc-123',
        },
        credentials: 'same-origin',
      },
    ]);
  });

  it('forwards Spring Security _csrf and _csrf_header meta tags on POST for session CSRF', async () => {
    const base = document.createElement('meta');
    base.name = 'varde-base-path';
    base.content = '/app/varde';
    const token = document.createElement('meta');
    token.name = '_csrf';
    token.content = 'session-csrf-token';
    const header = document.createElement('meta');
    header.name = '_csrf_header';
    header.content = 'X-CSRF-TOKEN';
    document.head.append(base, token, header);

    const calls: Array<{ url: string; headers: Record<string, string> }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init: RequestInit) => {
        calls.push({ url, headers: init.headers as Record<string, string> });
        return new Response(JSON.stringify({ resumed: 1 }), { status: 200 });
      }),
    );

    await api.resumeTask(7);

    expect(calls).toEqual([
      {
        url: '/app/varde/api/tasks/7/resume',
        headers: {
          Accept: 'application/json',
          'X-Varde-Csrf': '1',
          'X-CSRF-TOKEN': 'session-csrf-token',
        },
      },
    ]);
  });

  it('prefers raw XSRF-TOKEN cookie over masked meta token when header is X-XSRF-TOKEN (csrf.spa())', async () => {
    const token = document.createElement('meta');
    token.name = '_csrf';
    token.content = 'masked-xor-token';
    const header = document.createElement('meta');
    header.name = '_csrf_header';
    header.content = 'X-XSRF-TOKEN';
    document.head.append(token, header);
    document.cookie = 'XSRF-TOKEN=raw-cookie-token; path=/';

    const sentTokens: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (_url: string, init: RequestInit) => {
        sentTokens.push((init.headers as Record<string, string>)['X-XSRF-TOKEN']);
        return new Response(JSON.stringify({ resumed: 1 }), { status: 200 });
      }),
    );

    await api.resumeTask(9);
    expect(sentTokens).toEqual(['raw-cookie-token']);
  });

  it('retries once with masked meta token when CookieCsrfTokenRepository uses default XOR handler', async () => {
    const token = document.createElement('meta');
    token.name = '_csrf';
    token.content = 'masked-xor-token';
    const header = document.createElement('meta');
    header.name = '_csrf_header';
    header.content = 'X-XSRF-TOKEN';
    document.head.append(token, header);
    document.cookie = 'XSRF-TOKEN=raw-cookie-token; path=/';

    const sentTokens: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (_url: string, init: RequestInit) => {
        const sent = (init.headers as Record<string, string>)['X-XSRF-TOKEN'];
        sentTokens.push(sent);
        if (sent === 'raw-cookie-token') {
          return new Response('Invalid CSRF Token', { status: 403 });
        }
        return new Response(JSON.stringify({ resumed: 1 }), { status: 200 });
      }),
    );

    await api.resumeTask(10);
    await api.resumeTask(11);
    expect(sentTokens).toEqual(['raw-cookie-token', 'masked-xor-token', 'masked-xor-token']);
  });

  it('does not retry Varde authorization 403 responses', async () => {
    const token = document.createElement('meta');
    token.name = '_csrf';
    token.content = 'masked-xor-token';
    const header = document.createElement('meta');
    header.name = '_csrf_header';
    header.content = 'X-XSRF-TOKEN';
    document.head.append(token, header);
    document.cookie = 'XSRF-TOKEN=raw-cookie-token; path=/';

    const calls = vi.fn(async () => new Response(JSON.stringify({ error: 'forbidden' }), { status: 403 }));
    vi.stubGlobal('fetch', calls);

    await expect(api.resumeTask(12)).rejects.toThrow('forbidden');
    expect(calls).toHaveBeenCalledTimes(1);
  });
});

describe('concurrency overrides', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('formats perNode, globalMax, and batchSize combinations cleanly', () => {
    const base = { topic: 'orders', updatedAt: '2026-01-01T00:00:00Z', updatedBy: null };
    expect(concurrencyText(undefined)).toBeNull();
    expect(concurrencyText({ ...base, perNode: 4, globalMax: null, batchSize: null })).toBe('4 per node');
    expect(concurrencyText({ ...base, perNode: null, globalMax: 120, batchSize: null })).toBe('120 global');
    expect(concurrencyText({ ...base, perNode: null, globalMax: null, batchSize: 20 })).toBe('batch 20');
    expect(concurrencyText({ ...base, perNode: 40, globalMax: 120, batchSize: 20 })).toBe('40 per node, 120 global, batch 20');
  });

  it('posts only populated override parameters to the server', async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        urls.push(url);
        return new Response(JSON.stringify({ topic: 'orders' }), { status: 200 });
      }),
    );

    await api.setConcurrency('orders', { perNode: 40, globalMax: 120, batchSize: 20 });
    await api.setConcurrency('orders', { globalMax: 60 });
    await api.setConcurrency('orders', { batchSize: 15 });

    expect(urls).toEqual([
      '/api/topics/orders/concurrency?perNode=40&globalMax=120&batchSize=20',
      '/api/topics/orders/concurrency?globalMax=60',
      '/api/topics/orders/concurrency?batchSize=15',
    ]);
  });
});
