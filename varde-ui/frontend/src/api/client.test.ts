import { describe, expect, it } from 'vitest';
import { rateToPermitsPerMs, resolveBulkTarget } from './client';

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
    expect(resolveBulkTarget('cancel', 'FAILED')).toBeNull();
    expect(resolveBulkTarget('cancel', 'DONE')).toBeNull();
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
