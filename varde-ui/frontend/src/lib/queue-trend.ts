import type { QueueSample } from '@/api/types';

/** Four minutes of samples at the default refresh, and more at a slower one. */
export const MOST_SAMPLES = 40;

/**
 * What the queue looked like at each refresh since the dashboard was opened, oldest first. The server only knows how it looks
 * now, so the browser remembers the rest.
 */
export function addSample(earlier: QueueSample[] | undefined, latest: QueueSample): QueueSample[] {
  return [...(earlier ?? []), latest].slice(-MOST_SAMPLES);
}
