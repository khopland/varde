import { describe, expect, it } from 'vitest';
import { taskActions } from './task-actions';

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
