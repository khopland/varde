import { describe, expect, it } from 'vitest';
import { formatBytes, formatDurationMs, tryFormatJson } from './utils';

describe('formatters', () => {
  it('formats byte sizes cleanly', () => {
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(2048)).toBe('2.00 KB');
    expect(formatBytes(18_432_000)).toBe('17.6 MB');
    expect(formatBytes(null)).toBe('—');
  });

  it('formats durations across ms, seconds, minutes, and hours', () => {
    expect(formatDurationMs(420)).toBe('420ms');
    expect(formatDurationMs(2500)).toBe('2.5s');
    expect(formatDurationMs(125_000)).toBe('2m 5s');
    expect(formatDurationMs(3_720_000)).toBe('1h 2m');
  });

  it('pretty-prints valid JSON and preserves non-JSON text', () => {
    const valid = tryFormatJson('{"orderId":"ORD-1","ok":true}');
    expect(valid.isJson).toBe(true);
    expect(valid.formatted).toContain('\n  "orderId": "ORD-1"');

    const raw = tryFormatJson('plain text payload');
    expect(raw.isJson).toBe(false);
    expect(raw.formatted).toBe('plain text payload');
  });
});
