import type { Capabilities, DecodeCheck, TaskDetail, TaskState, TaskProgress } from '@/api/types';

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

/**
 * Why a dead letter's payload cannot be edited and revived by this user, or null if it can: they must be allowed to change
 * things and to see payloads, and the whole payload must be there to edit.
 */
export function editPayloadBlocker(
  task: Pick<TaskDetail, 'state' | 'payloadTruncated'> | undefined,
  capabilities: Pick<Capabilities, 'canMutate' | 'seesPayloads'> | undefined,
): string | null {
  if (task?.state !== 'FAILED') return 'Only dead letters can be revived';
  if (!capabilities?.canMutate) return 'You may only look';
  if (!capabilities.seesPayloads) return 'Payloads are not shown to you';
  if (task.payloadTruncated) return 'The payload is too large to edit here';
  return null;
}

/** Whether a payload is JSON, also when its content type has the version of the payload, as `json;v=2` does. */
export function isJson(contentType: string | null | undefined): boolean {
  return /^json(;v=\d+)?$/.test(contentType ?? 'json');
}

/** A problem with an edited payload that the server would refuse, found before sending it, or null. */
export function payloadProblem(text: string, contentType: string | null | undefined): string | null {
  if (!isJson(contentType) || text.trim() === '') return null;
  try {
    JSON.parse(text);
    return null;
  } catch (e) {
    return `Not valid JSON: ${e instanceof Error ? e.message : String(e)}`;
  }
}

/** What a decode check found: how many were checked, how many decode, and those that do not. */
export function summarizeDecodeChecks(checks: DecodeCheck[]): {
  checked: number;
  decoding: number;
  failing: DecodeCheck[];
} {
  const failing = checks.filter((c) => !c.decodes);
  return { checked: checks.length, decoding: checks.length - failing.length, failing };
}

/** A running task's progress as one line, such as `60% · Reserved 3 of 4 SKUs`. */
export function progressLabel(progress: TaskProgress | null | undefined): string | null {
  if (!progress) return null;
  const percent = Math.min(100, Math.max(0, Math.round(progress.percent)));
  return progress.detail ? `${percent}% · ${progress.detail}` : `${percent}%`;
}
