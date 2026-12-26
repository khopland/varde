import { describe, expect, it } from 'vitest';
import type { FlowRunDetail, FlowRunSummary } from '@/api/types';
import { buildFlowGraph, buildTimeline } from './flow-model';

function run(state: string, error: string | null = null): FlowRunSummary {
  return {
    runId: 'r-1',
    flowName: 'order',
    flowVersion: 1,
    state,
    inputJson: null,
    outputJson: null,
    error,
    parentRunId: null,
    rootRunId: 'r-1',
    createdAt: '2026-12-24T10:00:00Z',
    updatedAt: '2026-12-24T10:01:00Z',
    completedAt: null,
  };
}

function detail(state: string, resumesAt: string[], error: string | null = null): FlowRunDetail {
  return {
    run: run(state, error),
    events: [
      { seq: 1, stepPath: 'pay', branchPath: '', kind: 'STEP', status: 'OK', stepName: 'pay', payloadJson: '{"id":7}', createdAt: '2026-12-24T10:00:10Z' },
      { seq: 2, stepPath: 'approve', branchPath: '', kind: 'TIMER', status: 'PENDING', stepName: 'approve', payloadJson: null, createdAt: '2026-12-24T10:00:20Z' },
      { seq: 3, stepPath: 'comp/pay', branchPath: '', kind: 'COMPENSATION', status: 'OK', stepName: 'refund', payloadJson: null, createdAt: '2026-12-24T10:00:30Z' },
    ],
    state: {},
    signals: [],
    children: [],
    signalNames: [],
    replay: { resumesAt, patches: {}, problems: [] },
  };
}

describe('buildTimeline', () => {
  it('adds the steps a waiting run goes on at after what it has recorded', () => {
    const items = buildTimeline(detail('WAITING', ['approve', 'loop[1]/ship']));
    expect(items.map((i) => [i.key, i.state, i.frontier])).toEqual([
      ['event-1', 'COMPLETED', false],
      ['event-2', 'WAITING', true],
      ['event-3', 'COMPLETED', false],
      ['resume-loop[1]/ship', 'PENDING', true],
    ]);
    expect(items[3]).toMatchObject({ name: 'ship', branchPath: 'loop[1]', kind: 'NEXT', error: null });
    expect(items[2]).toMatchObject({ branchPath: 'comp', isCompensation: true });
  });

  it('puts the error of a failed run on the step it failed at', () => {
    const items = buildTimeline(detail('FAILED', ['ship'], 'boom'));
    expect(items.at(-1)).toMatchObject({ stepPath: 'ship', state: 'FAILED', error: 'boom', frontier: true });
    expect(items.filter((i) => i.error)).toHaveLength(1);
  });

  it('says which branch won a race of a plain method', () => {
    const at = '2026-12-24T10:00:10Z';
    const race = { seq: 1, stepPath: 'first', branchPath: '', kind: 'PARALLEL', status: 'OK', stepName: 'first', payloadJson: '1', createdAt: at };
    const late = { seq: 2, stepPath: 'first/1/late', branchPath: 'first/1', kind: 'STEP', status: 'OK', stepName: 'late', payloadJson: null, createdAt: at };
    const note = (source?: string) =>
      buildTimeline({ ...detail('COMPLETED', []), events: [{ ...race, source }, late] })[0].note;
    expect(note('Orders.java:12')).toBe('branch first/1 won');
    expect(note()).toBeUndefined(); // the builder has the number of branches there
  });

  it('shows only the journal when the server has not gone through the run', () => {
    expect(buildTimeline({ ...detail('FAILED', [], 'boom'), replay: null }).every((i) => !i.frontier)).toBe(true);
  });
});

describe('buildFlowGraph', () => {
  it('links each step to the one before it in its branch, undo steps to the main branch, and marks steps with their key', () => {
    const { nodes, edges } = buildFlowGraph(detail('WAITING', ['ship']));
    expect(nodes.map((n) => n.data.stepKey ?? null)).toEqual([null, 'event-1', 'event-2', 'event-3', 'resume-ship']);
    expect(edges.map((e) => [e.source, e.target])).toEqual([
      ['flow-root-r-1', 'node-event-1'],
      ['node-event-1', 'node-event-2'],
      ['node-event-2', 'node-event-3'],
      ['node-event-2', 'node-resume-ship'],
    ]);
  });
});
