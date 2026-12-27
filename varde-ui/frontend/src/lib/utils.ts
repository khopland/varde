import { clsx, type ClassValue } from 'clsx';
import { twMerge } from 'tailwind-merge';

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

export function formatNumber(n: number | null | undefined): string {
  if (n == null || Number.isNaN(n)) return '0';
  return new Intl.NumberFormat('en-US').format(n);
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes == null || bytes < 0) return '—';
  if (bytes < 1024) return `${bytes} B`;
  const units = ['KB', 'MB', 'GB', 'TB'];
  let val = bytes / 1024;
  let i = 0;
  while (val >= 1024 && i < units.length - 1) {
    val /= 1024;
    i++;
  }
  return `${val.toFixed(val >= 10 ? 1 : 2)} ${units[i]}`;
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (ms == null || ms < 0) return '—';
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(s < 10 ? 1 : 0)}s`;
  const m = Math.floor(s / 60);
  const remS = Math.round(s % 60);
  if (m < 60) return remS > 0 ? `${m}m ${remS}s` : `${m}m`;
  const h = Math.floor(m / 60);
  const remM = m % 60;
  return remM > 0 ? `${h}h ${remM}m` : `${h}h`;
}

export function formatRelativeTime(iso: string | null | undefined): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const diffSec = Math.round((date.getTime() - Date.now()) / 1000);
  const abs = Math.abs(diffSec);
  if (abs < 5) return 'just now';
  const suffix = diffSec < 0 ? 'ago' : '';
  const prefix = diffSec > 0 ? 'in ' : '';
  if (abs < 60) return `${prefix}${abs}s${suffix ? ' ' + suffix : ''}`;
  const min = Math.floor(abs / 60);
  if (min < 60) return `${prefix}${min}m${suffix ? ' ' + suffix : ''}`;
  const hr = Math.floor(min / 60);
  if (hr < 24) return `${prefix}${hr}h${suffix ? ' ' + suffix : ''}`;
  const days = Math.floor(hr / 24);
  return `${prefix}${days}d${suffix ? ' ' + suffix : ''}`;
}

export function formatTimestamp(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}

export function tryFormatJson(raw: string | null | undefined): { formatted: string; isJson: boolean } {
  if (!raw) return { formatted: '', isJson: false };
  try {
    JSON.parse(raw);
    return { formatted: indentJson(raw), isJson: true };
  } catch {
    return { formatted: raw, isJson: false };
  }
}

/**
 * Indents valid JSON and leaves every value as it is written. Parsing it and writing it again would change numbers that
 * JavaScript can't hold, such as ids over 2^53.
 */
function indentJson(json: string): string {
  let out = '';
  let depth = 0;
  const newLine = () => '\n' + '  '.repeat(depth);
  for (const [token] of json.matchAll(/"(?:[^"\\]|\\.)*"|\{\s*\}|\[\s*\]|[{}[\],:]|[^\s{}[\],:"]+/g)) {
    if (token === '{' || token === '[') {
      depth++;
      out += token + newLine();
    } else if (token === '}' || token === ']') {
      depth--;
      out += newLine() + token;
    } else if (token === ',') {
      out += token + newLine();
    } else if (token === ':') {
      out += ': ';
    } else {
      out += token.startsWith('{') ? '{}' : token.startsWith('[') ? '[]' : token;
    }
  }
  return out;
}

/** A rate as people say it: `25/s`, or `6/min` and `2/h` where the rate per second would be a fraction. */
export function formatRate(perSecond: number): string {
  const [rate, unit] =
    perSecond >= 1 ? [perSecond, 's'] : perSecond * 60 >= 1 ? [perSecond * 60, 'min'] : [perSecond * 3600, 'h'];
  return `${Number(rate.toPrecision(rate >= 100 ? 6 : 3))}/${unit}`;
}
