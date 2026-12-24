import { describe, expect, it } from 'vitest';
import type { FlowAction } from '@/api/types';
import { availableActions, canResetRun, canSignalRun, isResettableStep, signalPayloadError } from './flow-actions';

describe('availableActions', () => {
  it.each<[string, FlowAction[]]>([
    ['RUNNING', ['cancel', 'terminate']],
    ['WAITING', ['cancel', 'terminate']],
    ['COMPENSATING', ['terminate']],
    ['COMPLETED', []],
    ['FAILED', ['retry', 'rerun']],
    ['CANCELLED', ['retry', 'rerun']],
    ['TERMINATED', ['retry', 'rerun']],
    ['STUCK', ['revive', 'rerun', 'terminate']],
    ['COMPENSATION_FAILED', ['revive', 'terminate']],
  ])('offers what the server accepts for a %s run', (state, expected) => {
    expect(availableActions(state)).toEqual(expected);
    expect(availableActions(state.toLowerCase())).toEqual(expected);
  });
});

describe('canResetRun', () => {
  it.each<[string, boolean]>([
    ['COMPLETED', true],
    ['FAILED', true],
    ['CANCELLED', true],
    ['TERMINATED', true],
    ['STUCK', true],
    ['RUNNING', false],
    ['WAITING', false],
    ['COMPENSATING', false],
    ['COMPENSATION_FAILED', false],
  ])('resets a %s run: %s', (state, expected) => {
    expect(canResetRun(state)).toBe(expected);
    expect(canResetRun(state.toLowerCase())).toBe(expected);
  });
});

describe('canSignalRun', () => {
  it('signals only runs that have not ended', () => {
    expect(['RUNNING', 'WAITING', 'STUCK', 'COMPENSATING'].map(canSignalRun)).toEqual([true, true, true, true]);
    expect(['COMPLETED', 'failed', 'CANCELLED', 'TERMINATED'].map(canSignalRun)).toEqual([false, false, false, false]);
  });
});

describe('isResettableStep', () => {
  it('resets to steps, not to undo steps', () => {
    expect(isResettableStep('STEP', 'charge')).toBe(true);
    expect(isResettableStep('SIGNAL', 'loop[2]/approve')).toBe(true);
    expect(isResettableStep('COMPENSATION', 'comp/charge')).toBe(false);
    expect(isResettableStep('STEP', '')).toBe(false);
  });
});

describe('signalPayloadError', () => {
  it('accepts nothing or JSON', () => {
    expect(signalPayloadError('')).toBeNull();
    expect(signalPayloadError('  ')).toBeNull();
    expect(signalPayloadError('{"by":"ann"}')).toBeNull();
    expect(signalPayloadError('"text"')).toBeNull();
    expect(signalPayloadError('{by: ann}')).toMatch(/^Not JSON/);
  });
});
