import type { FlowAction } from '@/api/types';

/** The states each action applies to: those FlowAdmin accepts. In any other it does nothing. */
const ACTION_STATES: Record<FlowAction, readonly string[]> = {
  revive: ['STUCK', 'COMPENSATION_FAILED'],
  retry: ['FAILED', 'CANCELLED', 'TERMINATED'],
  rerun: ['FAILED', 'CANCELLED', 'TERMINATED', 'STUCK'],
  cancel: ['RUNNING', 'WAITING'],
  terminate: ['RUNNING', 'WAITING', 'COMPENSATING', 'STUCK', 'COMPENSATION_FAILED'],
};

const ACTIONS: readonly FlowAction[] = ['revive', 'retry', 'rerun', 'cancel', 'terminate'];

export function availableActions(state: string): FlowAction[] {
  const s = state.toUpperCase();
  return ACTIONS.filter((action) => ACTION_STATES[action].includes(s));
}

/** The states in which `resetToStep` reopens a run: it has ended, or is stuck. */
const RESETTABLE_STATES: readonly string[] = ['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED', 'STUCK'];

export function canResetRun(state: string): boolean {
  return RESETTABLE_STATES.includes(state.toUpperCase());
}

/** Whether a run can get a signal: one that has not ended. */
export function canSignalRun(state: string): boolean {
  return !['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED'].includes(state.toUpperCase());
}

/** Whether an entry of the journal names a step that a run can be reset to: not an undo step. */
export function isResettableStep(kind: string, stepPath: string): boolean {
  return kind.toUpperCase() !== 'COMPENSATION' && stepPath.trim() !== '';
}

/** Why a signal's payload cannot be sent as it is, or null if it can: empty, for none, or JSON. */
export function signalPayloadError(payloadJson: string): string | null {
  if (payloadJson.trim() === '') return null;
  try {
    JSON.parse(payloadJson);
    return null;
  } catch (e) {
    return `Not JSON: ${e instanceof Error ? e.message : String(e)}`;
  }
}
