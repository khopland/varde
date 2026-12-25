import { afterEach, describe, expect, it, vi } from 'vitest';
import { api, mapBackendState, rateToPermitsPerMs, resolveBulkTarget, toQueueStateParam } from './client';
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

describe('rateToPermitsPerMs', () => {
  it('preserves integer and fractional rates accurately', () => {
    expect(rateToPermitsPerMs(10)).toEqual({ permits: 10, perMs: 1000 });
    expect(rateToPermitsPerMs(0.5)).toEqual({ permits: 1, perMs: 2000 });
    expect(rateToPermitsPerMs(2.5)).toEqual({ permits: 5, perMs: 2000 });
    expect(rateToPermitsPerMs(0.25)).toEqual({ permits: 1, perMs: 4000 });
  });
});

describe('feed admin client methods', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('exposes feedAdmin capability and wires peek, seek, skip-failing, and replay routes', async () => {
    const calls: Array<{ url: string; method: string; csrf: string | null }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        const headers = (init?.headers ?? {}) as Record<string, string>;
        calls.push({ url, method: String(init?.method ?? 'GET'), csrf: headers['X-Varde-Csrf'] ?? null });
        if (url === '/api/capabilities') {
          return new Response(
            JSON.stringify({ flow: false, feed: true, feedAdmin: true, recurring: false, writable: true, payloads: true }),
            { status: 200 },
          );
        }
        if (url.includes('/peek')) {
          return new Response(
            JSON.stringify({ feed: 'orders', partition: 'p0', cursor: '10', entries: [{ id: 1 }], nextCursor: '11', more: false }),
            { status: 200 },
          );
        }
        if (url.includes('/replays/') && url.endsWith('/cancel')) {
          return new Response(JSON.stringify({ cancelled: true }), { status: 200 });
        }
        if (url.includes('/replays')) {
          return new Response(JSON.stringify({ replayId: 'r-42' }), { status: 200 });
        }
        if (url.includes('/skip-failing')) {
          return new Response(JSON.stringify({ skipped: 2 }), { status: 200 });
        }
        return new Response(JSON.stringify({ sought: true }), { status: 200 });
      }),
    );

    const caps = await api.capabilities();
    expect(caps.feedAdmin).toBe(true);
    const page = await api.peekFeedPartition('orders', 'p0', { cursor: '10', backward: true, limit: 5 });
    expect(page.entries).toEqual([{ id: 1 }]);
    expect(await api.seekFeedPartition('orders', 'p0', { cursor: '15' })).toEqual({ sought: true });
    expect(await api.skipFailingFeed('orders', 2)).toEqual({ skipped: 2 });
    expect(await api.startFeedReplay('orders', { partition: 'p0', fromCursor: '1', toCursor: '5' })).toEqual({ replayId: 'r-42' });
    expect(await api.cancelFeedReplay('orders', 'r-42')).toEqual({ cancelled: true });

    expect(calls.map((c) => `${c.method} ${c.url}`)).toEqual([
      'GET /api/capabilities',
      'GET /api/feeds/orders/partitions/p0/peek?cursor=10&backward=true&limit=5',
      'POST /api/feeds/orders/partitions/p0/seek?cursor=15',
      'POST /api/feeds/orders/skip-failing?count=2',
      'POST /api/feeds/orders/replays?partition=p0&fromCursor=1&toCursor=5',
      'POST /api/feeds/orders/replays/r-42/cancel',
    ]);
    expect(calls.slice(2).every((c) => c.csrf === '1')).toBe(true);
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

describe('workflow operations', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('posts a signal with its payload as the body, and a reset with its step', async () => {
    const calls: Array<{ url: string; method: string; body: unknown; csrf: string | null }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init: RequestInit) => {
        const headers = init.headers as Record<string, string>;
        calls.push({ url, method: String(init.method), body: init.body, csrf: headers['X-Varde-Csrf'] ?? null });
        const body = url.includes('/signal') ? { delivery: 'DELIVERED' } : { updated: true };
        return new Response(JSON.stringify(body), { status: 200 });
      }),
    );

    expect(await api.flowSignal('r 1', { name: ' approval ', payloadJson: ' {"by":"ann"} ', dedupKey: ' t-9 ' })).toEqual({
      delivery: 'DELIVERED',
    });
    expect(await api.flowSignal('r1', { name: 'go', payloadJson: '' })).toEqual({ delivery: 'DELIVERED' });
    expect(await api.flowResetToStep('r1', 'loop[2]/charge')).toEqual({ updated: true });
    expect(calls).toEqual([
      {
        url: '/api/flows/runs/r%201/signal?name=approval&dedupKey=t-9',
        method: 'POST',
        body: '{"by":"ann"}',
        csrf: '1',
      },
      { url: '/api/flows/runs/r1/signal?name=go', method: 'POST', body: '', csrf: '1' },
      { url: '/api/flows/runs/r1/reset?step=loop%5B2%5D%2Fcharge', method: 'POST', body: undefined, csrf: '1' },
    ]);
  });

  it('reads the server error of a signal that no step waits for', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(JSON.stringify({ error: "No step waits for signal 'x'" }), { status: 400 })),
    );
    await expect(api.flowSignal('r1', { name: 'x', payloadJson: '{}' })).rejects.toThrow("No step waits for signal 'x'");
  });
});

describe('embedded base path and XSRF forwarding', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    document.head.querySelectorAll('meta[name="varde-base-path"]').forEach((el) => el.remove());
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
});
