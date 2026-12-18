import type { TaskState } from '@/api/types';

/** Which single-task operator actions apply to a task in {@code state}. */
export interface TaskActions {
  revive: boolean;
  discard: boolean;
  runNow: boolean;
  cancel: boolean;
  suspend: boolean;
  resume: boolean;
}

export function taskActions(state: TaskState | undefined): TaskActions {
  const waiting = state === 'READY' || state === 'RETRY';
  return {
    revive: state === 'FAILED',
    discard: state === 'FAILED',
    runNow: waiting,
    // A suspended task is still queued, so it can be cancelled without resuming it first
    cancel: waiting || state === 'RUNNING' || state === 'SUSPENDED',
    // Only tasks no worker holds: a running task finishes its attempt first
    suspend: waiting,
    resume: state === 'SUSPENDED',
  };
}
