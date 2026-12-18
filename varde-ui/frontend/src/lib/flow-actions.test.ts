import { describe, expect, it } from 'vitest';
import type { FlowAction } from '@/api/types';
import { availableActions } from './flow-actions';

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
