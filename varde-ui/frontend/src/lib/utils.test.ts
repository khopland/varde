import { describe, expect, it } from 'vitest';
import { formatBytes, formatDurationMs, formatRate, tryFormatJson } from './utils';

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

  it('indents JSON without changing what it says', () => {
    const json = '{"id":12345678901234567890,"price":1.0,"2":"b","1":"a, {b}: \\"c\\"","none":[ ],"list":[1,{}],"ok":true}';
    const { formatted } = tryFormatJson(json);
    expect(formatted).toBe(`{
  "id": 12345678901234567890,
  "price": 1.0,
  "2": "b",
  "1": "a, {b}: \\"c\\"",
  "none": [],
  "list": [
    1,
    {}
  ],
  "ok": true
}`);
  });

  it('indents JSON as JSON.stringify does where that changes nothing', () => {
    for (const value of [1, 'x', null, [], {}, [[]], { a: [{ b: null, c: 'd\n"\\' }], e: -1.5e-7 }]) {
      expect(tryFormatJson(JSON.stringify(value)).formatted).toBe(JSON.stringify(value, null, 2));
      expect(tryFormatJson(JSON.stringify(value, null, 4)).formatted).toBe(JSON.stringify(value, null, 2));
    }
  });

  it('shows slow rates per minute or hour', () => {
    expect(formatRate(25)).toBe('25/s');
    expect(formatRate(2.5)).toBe('2.5/s');
    expect(formatRate(1 / 60)).toBe('1/min');
    expect(formatRate(2 / 3600)).toBe('2/h');
  });
});
