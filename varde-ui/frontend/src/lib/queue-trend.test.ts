import { describe, expect, it } from 'vitest';
import type { QueueSample } from '@/api/types';
import { addSample, MOST_SAMPLES } from './queue-trend';

describe('addSample', () => {
  it('keeps the latest, oldest first', () => {
    let samples: QueueSample[] | undefined;
    for (let i = 0; i <= MOST_SAMPLES; i++) {
      samples = addSample(samples, { at: '', ready: i, oldestReadyAgeMs: 0 });
    }
    expect(samples).toHaveLength(MOST_SAMPLES);
    expect(samples?.[0].ready).toBe(1);
    expect(samples?.at(-1)?.ready).toBe(MOST_SAMPLES);
  });
});
