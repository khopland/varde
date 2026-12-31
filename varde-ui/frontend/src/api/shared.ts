import type { BulkAction, TaskSummary } from './types';

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

/**
 * Mount path of the dashboard when embedded under a sub-path (for example `/varde`),
 * injected by `VardeUi` into `<meta name="varde-base-path" content="/varde">`.
 * Returns `""` when mounted at root.
 */
export function getBasePath(): string {
  if (typeof document === 'undefined') return '';
  const raw = document.querySelector('meta[name="varde-base-path"]')?.getAttribute('content')?.trim() ?? '';
  if (!raw || raw === '/') return '';
  const withLead = raw.startsWith('/') ? raw : `/${raw}`;
  return withLead.endsWith('/') ? withLead.slice(0, -1) : withLead;
}

/** Reads Spring Security CSRF metadata injected into `<head>` by `VardeUiController`. */
export function getMetaCsrfToken(): { header: string; token: string } | null {
  if (typeof document === 'undefined') return null;
  const metaToken = document.querySelector('meta[name="_csrf"]')?.getAttribute('content')?.trim() ?? '';
  if (!metaToken) return null;
  const metaHeader =
    document.querySelector('meta[name="_csrf_header"]')?.getAttribute('content')?.trim() || 'X-CSRF-TOKEN';
  return { header: metaHeader, token: metaToken };
}

/**
 * Resolves the CSRF header + token for `POST` requests.
 *
 * When Spring Security's `csrf.spa()` is active, the `XSRF-TOKEN` cookie holds the raw token expected in
 * `X-XSRF-TOKEN`, while `<meta name="_csrf">` holds the XOR-masked token — so the cookie is preferred when
 * `metaHeader === 'X-XSRF-TOKEN'` unless `preferMeta` is set. For default session CSRF (`X-CSRF-TOKEN`),
 * `<meta name="_csrf">` is used directly.
 */
export function getCsrfToken(preferMeta = false): { header: string; token: string } | null {
  const meta = getMetaCsrfToken();
  const xsrf = getXsrfCookie();
  if (!preferMeta && xsrf && (!meta || meta.header.toUpperCase() === 'X-XSRF-TOKEN')) {
    return { header: 'X-XSRF-TOKEN', token: xsrf };
  }
  if (meta) {
    return meta;
  }
  if (xsrf) {
    return { header: 'X-XSRF-TOKEN', token: xsrf };
  }
  return null;
}

/** Reads the standard `XSRF-TOKEN` cookie (used by Spring Security's `CookieCsrfTokenRepository`), if present. */
export function getXsrfCookie(): string {
  if (typeof document === 'undefined' || !document.cookie) return '';
  for (const part of document.cookie.split(';')) {
    const eq = part.indexOf('=');
    if (eq > 0 && part.slice(0, eq).trim() === 'XSRF-TOKEN') {
      try {
        return decodeURIComponent(part.slice(eq + 1).trim());
      } catch {
        return part.slice(eq + 1).trim();
      }
    }
  }
  return '';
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
