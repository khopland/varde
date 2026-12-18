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
