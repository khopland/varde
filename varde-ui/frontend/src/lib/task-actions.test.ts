import { describe, expect, it } from 'vitest';
import { editPayloadBlocker, payloadProblem, progressLabel, summarizeDecodeChecks, taskActions } from './task-actions';

describe('taskActions', () => {
  it('offers suspend for waiting tasks and resume only for suspended ones', () => {
    expect(taskActions('READY')).toMatchObject({ suspend: true, resume: false, runNow: true, cancel: true });
    expect(taskActions('RETRY')).toMatchObject({ suspend: true, resume: false, runNow: true, cancel: true });
    expect(taskActions('SUSPENDED')).toEqual({
      revive: false,
      discard: false,
      runNow: false,
      cancel: true,
      suspend: false,
      resume: true,
    });
  });

  it('never suspends running or finished tasks', () => {
    expect(taskActions('RUNNING')).toMatchObject({ suspend: false, resume: false, cancel: true });
    expect(taskActions('FAILED')).toMatchObject({ suspend: false, resume: false, revive: true, discard: true });
    expect(taskActions('DONE')).toMatchObject({ suspend: false, resume: false, cancel: false, runNow: false });
    expect(taskActions(undefined)).toMatchObject({ suspend: false, resume: false, cancel: false });
  });
});

describe('editPayloadBlocker', () => {
  const editor = { canMutate: true, seesPayloads: true };

  it('lets an editor who sees payloads edit a whole dead letter', () => {
    expect(editPayloadBlocker({ state: 'FAILED', payloadTruncated: false }, editor)).toBeNull();
  });

  it('refuses viewers, users who do not see payloads, truncated payloads and live tasks', () => {
    expect(editPayloadBlocker({ state: 'FAILED' }, { canMutate: false, seesPayloads: true })).toMatch(/look/);
    expect(editPayloadBlocker({ state: 'FAILED' }, { canMutate: true, seesPayloads: false })).toMatch(/not shown/);
    expect(editPayloadBlocker({ state: 'FAILED', payloadTruncated: true }, editor)).toMatch(/too large/);
    expect(editPayloadBlocker({ state: 'FAILED', payloadBinary: true }, editor)).toMatch(/not text/);
    expect(editPayloadBlocker({ state: 'RUNNING' }, editor)).toMatch(/dead letters/);
    expect(editPayloadBlocker({ state: 'FAILED' }, undefined)).not.toBeNull();
  });
});

describe('payloadProblem', () => {
  it('checks JSON payloads only', () => {
    expect(payloadProblem('{"a":1}', 'json')).toBeNull();
    expect(payloadProblem('{"a":', 'json')).toMatch(/Not valid JSON/);
    expect(payloadProblem('{"a":', null)).toMatch(/Not valid JSON/);
    expect(payloadProblem('not json', 'text')).toBeNull();
    expect(payloadProblem('  ', 'json')).toBeNull();
  });
});

describe('summarizeDecodeChecks', () => {
  it('counts what decodes and lists what does not', () => {
    const summary = summarizeDecodeChecks([
      { taskId: 1, contentType: 'json', decodes: true, error: null },
      { taskId: 2, contentType: 'json', decodes: false, error: 'Unexpected token' },
      { taskId: 3, contentType: 'json', decodes: false, error: null },
    ]);
    expect(summary.checked).toBe(3);
    expect(summary.decoding).toBe(1);
    expect(summary.failing.map((f) => f.taskId)).toEqual([2, 3]);
  });
});

describe('progressLabel', () => {
  it('shows the percent and the detail', () => {
    expect(progressLabel({ percent: 60, detail: 'Reserved 3 of 4', at: '2026-12-24T10:00:00Z' })).toBe('60% · Reserved 3 of 4');
    expect(progressLabel({ percent: 5, detail: null, at: '2026-12-24T10:00:00Z' })).toBe('5%');
    expect(progressLabel(null)).toBeNull();
  });
});
