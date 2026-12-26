import type { AdminAction } from '@/api/types';
import { formatNumber } from './utils';

/** One action, or several of the same that followed each other, as when the dashboard changes many tasks in steps. */
export interface ActionGroup {
  /** The latest of them. */
  action: AdminAction;
  calls: number;
  tasks: number;
}

const STEP_MS = 60_000;

/** Joins what one person did over and over within a minute. Expects the latest first. */
export function groupActions(actions: AdminAction[]): ActionGroup[] {
  const groups: ActionGroup[] = [];
  let previous: AdminAction | undefined;
  for (const action of actions) {
    const last = groups.at(-1);
    if (last && previous && action.tasks > 0 && isStepOf(action, previous)) {
      last.calls++;
      last.tasks += action.tasks;
    } else {
      groups.push({ action, calls: 1, tasks: action.tasks });
    }
    previous = action;
  }
  return groups;
}

function isStepOf(earlier: AdminAction, later: AdminAction): boolean {
  return (
    earlier.kind === later.kind &&
    earlier.kind !== 'CANCEL_BATCH' &&
    earlier.topic === later.topic &&
    earlier.who === later.who &&
    earlier.node === later.node &&
    earlier.detail === later.detail &&
    Date.parse(later.at) - Date.parse(earlier.at) < STEP_MS
  );
}

/** Says what was done: "Revived 500 tasks", or "Revived this task and 499 others" where it is shown for one of them. */
export function describeAction({ action, tasks }: ActionGroup, forTask = false): string {
  const count = `${formatNumber(tasks)} ${tasks === 1 ? 'task' : 'tasks'}`;
  const others = tasks - 1;
  const what = !forTask
    ? count
    : others > 0
      ? `this task and ${formatNumber(others)} ${others === 1 ? 'other' : 'others'}`
      : 'this task';
  switch (action.kind) {
    case 'CANCEL':
      return `Cancelled ${what}`;
    case 'RUN_NOW':
      return `Let ${what} run now`;
    case 'RESCHEDULE':
      return `Rescheduled ${what}`;
    case 'REPRIORITIZE':
      return `Changed the priority of ${what}`;
    case 'SUSPEND':
      return `Suspended ${what}`;
    case 'RESUME':
      return `Resumed ${what}`;
    case 'REVIVE':
      return `Revived ${what}`;
    case 'DISCARD':
      return `Discarded ${what}`;
    case 'REPLAY':
      return `Replayed ${what}`;
    case 'PUSH':
      return `Pushed ${what} by hand`;
    case 'CANCEL_BATCH':
      return `Cancelled batch ${action.batchId}, with ${count} left`;
    case 'PAUSE_TOPIC':
      return 'Paused the topic';
    case 'RESUME_TOPIC':
      return 'Resumed the topic';
    case 'DELETE_TOPIC':
      return 'Deleted the topic';
    case 'SET_RATE_LIMIT':
      return 'Set the rate limit';
    case 'CLEAR_RATE_LIMIT':
      return 'Removed the rate limit';
    case 'SET_CONCURRENCY':
      return 'Set the concurrency';
    case 'CLEAR_CONCURRENCY':
      return 'Removed the concurrency';
    default:
      return 'Did something that this version of Varde does not know';
  }
}
