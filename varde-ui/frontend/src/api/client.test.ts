import { afterEach, describe, expect, it, vi } from 'vitest';
import { api, mapBackendState, rateToPermitsPerMs, resolveBulkTarget, toQueueStateParam } from './client';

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

describe('rateToPermitsPerMs', () => {
  it('preserves integer and fractional rates accurately', () => {
    expect(rateToPermitsPerMs(10)).toEqual({ permits: 10, perMs: 1000 });
    expect(rateToPermitsPerMs(0.5)).toEqual({ permits: 1, perMs: 2000 });
    expect(rateToPermitsPerMs(2.5)).toEqual({ permits: 5, perMs: 2000 });
    expect(rateToPermitsPerMs(0.25)).toEqual({ permits: 1, perMs: 4000 });
  });
});
