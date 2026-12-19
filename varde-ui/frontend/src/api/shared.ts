import type { BulkAction, TaskSummary } from './types';

const TOKEN_STORAGE_KEY = 'varde_ui_bearer_token';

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
