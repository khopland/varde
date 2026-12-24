import { describe, expect, it } from 'vitest';
import type { AdminAction } from '@/api/types';
import { describeAction, groupActions } from './admin-actions';

function action(over: Partial<AdminAction>): AdminAction {
  return {
    id: 1,
    at: '2026-12-23T12:00:00Z',
    kind: 'REVIVE',
    topic: 'mail',
    batchId: null,
    who: 'kari',
    node: 'node-1',
    detail: null,
    tasks: 500,
    taskIds: [1],
    copyIds: [2],
    ...over,
  };
}

describe('groupActions', () => {
  it('joins the steps of one long action, however long it took', () => {
    const steps = [
      action({ id: 3, at: '2026-12-23T12:01:30Z', tasks: 20 }),
      action({ id: 2, at: '2026-12-23T12:00:45Z' }),
      action({ id: 1 }),
    ];
    const groups = groupActions(steps);
    expect(groups).toEqual([{ action: steps[0], calls: 3, tasks: 1020 }]);
    expect(describeAction(groups[0])).toBe('Revived 1,020 tasks');
  });

  it('keeps apart what differs', () => {
    const latest = action({ id: 2 });
    for (const other of [
      { kind: 'DISCARD' },
      { topic: 'orders' },
      { who: null },
      { node: 'node-2' },
      { detail: 'why' },
      { at: '2026-12-23T11:59:00Z' },
    ]) {
      expect(groupActions([latest, action(other)])).toHaveLength(2);
    }
    const pause = action({ kind: 'PAUSE_TOPIC', tasks: 0 });
    expect(groupActions([pause, pause])).toHaveLength(2);
  });
});

describe('describeAction', () => {
  const describeOne = (over: Partial<AdminAction>, forTask = false) =>
    describeAction({ action: action(over), calls: 1, tasks: over.tasks ?? 500 }, forTask);

  it('speaks of the task that it is shown for', () => {
    expect(describeOne({ tasks: 1 })).toBe('Revived 1 task');
    expect(describeOne({ tasks: 1 }, true)).toBe('Revived this task');
    expect(describeOne({ tasks: 2 }, true)).toBe('Revived this task and 1 other');
    expect(describeOne({ tasks: 500 }, true)).toBe('Revived this task and 499 others');
    expect(describeOne({ kind: 'CANCEL_BATCH', batchId: 7, tasks: 3 }, true)).toBe('Cancelled batch 7, with 3 tasks left');
  });

  it('has words for what a newer server sends', () => {
    expect(describeOne({ kind: 'SOMETHING_NEW' })).toContain('does not know');
  });
});
