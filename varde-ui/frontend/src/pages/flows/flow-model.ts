import { MarkerType, type Edge, type Node } from '@xyflow/react';
import { Ban, Play, RefreshCw, RotateCcw, XCircle } from 'lucide-react';
import type * as React from 'react';
import type { FlowAction, FlowRunDetail, FlowRunSummary } from '@/api/types';
import type { DagNodeData } from '@/lib/dag-layout';
import { formatDurationMs, formatRelativeTime } from '@/lib/utils';

export const ACTIVE_STATES = new Set(['RUNNING', 'WAITING', 'COMPENSATING']);
export const ATTENTION_STATES = new Set(['FAILED', 'STUCK', 'COMPENSATION_FAILED']);
export const TERMINAL_STATES = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED']);

export function inferEventState(kind: string, status?: string): string {
  const s = (status ?? '').toUpperCase();
  const k = kind.toUpperCase();
  if (s === 'FAILED' || s === 'TIMED_OUT' || k.includes('FAIL') || k.includes('ERROR')) return 'FAILED';
  if (s === 'SKIPPED' || k.includes('CANCEL')) return 'CANCELLED';
  if (s === 'PENDING') return 'WAITING';
  return 'COMPLETED';
}

export function parentBranchOf(branch: string): string {
  if (!branch || branch === 'comp') return '';
  const slash = branch.lastIndexOf('/');
  return slash > 0 ? branch.slice(0, slash) : '';
}

export function runDurationMs(run: FlowRunSummary): number | null {
  const start = Date.parse(run.createdAt);
  const end = Date.parse(run.completedAt ?? run.updatedAt);
  if (Number.isNaN(start) || Number.isNaN(end) || end < start) return null;
  return end - start;
}

export const ACTION_META: Record<
  FlowAction,
  {
    label: string;
    description: string;
    needsReason: boolean;
    variant: 'default' | 'secondary' | 'outline' | 'destructive';
    icon: React.ComponentType<{ className?: string }>;
  }
> = {
  revive: {
    label: 'Revive',
    description: 'Resume this stuck run, or its failed compensations, after a fix has been deployed.',
    needsReason: false,
    variant: 'default',
    icon: Play,
  },
  retry: {
    label: 'Retry from failure',
    description: 'Reopen this ended run and go on from where it stopped, keeping its completed steps.',
    needsReason: false,
    variant: 'secondary',
    icon: RefreshCw,
  },
  rerun: {
    label: 'Rerun from start',
    description: 'Start a fresh generation from the original input while keeping this run ID.',
    needsReason: false,
    variant: 'outline',
    icon: RotateCcw,
  },
  cancel: {
    label: 'Cancel',
    description: 'Request graceful cancellation. Registered saga compensations will run in LIFO order.',
    needsReason: true,
    variant: 'outline',
    icon: Ban,
  },
  terminate: {
    label: 'Terminate',
    description: 'Immediately force-stop this run without running saga compensations.',
    needsReason: true,
    variant: 'destructive',
    icon: XCircle,
  },
};

/** A step of a run as the timeline, the graph and the inspector show it. */
export interface TimelineItem {
  /** Unique in the run. */
  key: string;
  stepPath: string;
  name: string;
  kind: string;
  /** The journal's status, or empty for a step the run has not recorded. */
  status: string;
  /** What `StatusBadge` shows. */
  state: string;
  branchPath: string;
  durationMs?: number;
  payloadJson: string | null;
  createdAt: string | null;
  /** The line of code that made the step, if the workflow is a plain method. */
  source: string | null;
  /** A step the run goes on at, which it has not done. */
  frontier: boolean;
  /** What a race of a plain method came to. */
  note?: string;
  /** The run's error, on the step that it ended at. */
  error: string | null;
  isCompensation: boolean;
}

/**
 * The steps of a run in the order it recorded them, and then the steps that it goes on at when it resumes, which the
 * server finds by going through the run with its code. A run that has failed or is stuck failed at one of those: they
 * carry its error.
 */
export function buildTimeline(detail: FlowRunDetail): TimelineItem[] {
  const failed = ATTENTION_STATES.has(detail.run.state.toUpperCase()) ? detail.run.error : null;
  const items: TimelineItem[] = detail.events.map((ev) => ({
    key: `event-${ev.seq}`,
    stepPath: ev.stepPath,
    name: ev.stepName,
    kind: ev.kind,
    status: ev.status,
    state: inferEventState(ev.kind, ev.status),
    branchPath: ev.kind === 'COMPENSATION' ? 'comp' : ev.branchPath,
    durationMs: ev.durationMs,
    payloadJson: ev.payloadJson,
    createdAt: ev.createdAt,
    source: ev.source ?? null,
    frontier: false,
    error: null,
    isCompensation: ev.kind === 'COMPENSATION',
  }));
  // Only the branches of a race have a number between slashes in a plain method, and its entry has that of the winner
  for (const item of items) {
    const winner = `${item.stepPath}/${item.payloadJson}`;
    if (item.kind === 'PARALLEL' && item.source && /^\d+$/.test(item.payloadJson ?? '')
      && items.some((other) => other.branchPath === winner || other.branchPath.startsWith(`${winner}/`))) {
      item.note = `branch ${winner} won`;
    }
  }
  for (const path of detail.replay?.resumesAt ?? []) {
    const pending = items.find((item) => !item.isCompensation && item.stepPath === path);
    if (pending) {
      pending.frontier = true;
      pending.error = failed;
      if (failed) pending.state = 'FAILED';
      continue;
    }
    const slash = path.lastIndexOf('/');
    items.push({
      key: `resume-${path}`,
      stepPath: path,
      name: path.slice(slash + 1),
      kind: 'NEXT',
      status: '',
      state: failed ? 'FAILED' : TERMINAL_STATES.has(detail.run.state.toUpperCase()) ? 'CANCELLED' : 'PENDING',
      branchPath: slash > 0 ? path.slice(0, slash) : '',
      payloadJson: null,
      createdAt: null,
      source: null,
      frontier: true,
      error: failed,
      isCompensation: false,
    });
  }
  return items;
}

/** The execution graph of a run: the run, each step under the one it follows, the steps it goes on at, and child runs. */
export function buildFlowGraph(detail: FlowRunDetail): { nodes: Node<DagNodeData>[]; edges: Edge[] } {
  if (!detail) return { nodes: [], edges: [] };
  const { run, children } = detail;
  const nodes: Node<DagNodeData>[] = [];
  const edges: Edge[] = [];

  const rootId = `flow-root-${run.runId}`;
  nodes.push({
    id: rootId,
    type: 'varde',
    position: { x: 0, y: 0 },
    data: {
      title: `${run.flowName} v${run.flowVersion}`,
      subtitle: run.businessKey ? `key: ${run.businessKey}` : run.runId,
      state: run.state,
      meta: (run.generation ?? 0) > 0 ? `gen ${run.generation}` : formatRelativeTime(run.updatedAt),
      error: run.error,
      kind: 'flow',
      runId: run.runId,
    },
  });

  const lastOfBranch = new Map<string, string>();
  const resolveParent = (branch: string): string => {
    for (let cur = branch; ; cur = parentBranchOf(cur)) {
      const last = lastOfBranch.get(cur);
      if (last || !cur) return last ?? rootId;
    }
  };

  const childStartNodeIds: string[] = [];

  for (const item of buildTimeline(detail)) {
    const nodeId = `node-${item.key}`;
    const branch = item.branchPath;
    const parentNodeId = resolveParent(branch);

    const subtitleParts: string[] = [item.frontier && item.kind === 'NEXT' ? 'resumes here' : item.kind];
    if (branch) subtitleParts.push(item.isCompensation ? 'saga comp' : `branch ${branch}`);

    nodes.push({
      id: nodeId,
      type: 'varde',
      position: { x: 0, y: 0 },
      data: {
        title: item.name,
        subtitle: subtitleParts.join(' · '),
        state: item.state,
        meta: item.durationMs
          ? formatDurationMs(item.durationMs)
          : (item.note ?? (item.createdAt ? formatRelativeTime(item.createdAt) : 'not done yet')),
        error: item.error,
        kind: item.state === 'WAITING' || item.state === 'PENDING' ? 'wait' : 'step',
        stepKey: item.key,
      },
    });
    edges.push({
      id: `fe-${parentNodeId}-${nodeId}`,
      source: parentNodeId,
      target: nodeId,
      animated: item.state === 'RUNNING' || item.state === 'WAITING' || item.state === 'PENDING',
      markerEnd: { type: MarkerType.ArrowClosed, width: 15, height: 15 },
      style: {
        stroke: item.state === 'FAILED' ? '#ef4444' : item.isCompensation ? '#f59e0b' : 'var(--muted-foreground)',
        strokeWidth: 1.5,
        strokeDasharray: item.isCompensation || (item.frontier && item.kind === 'NEXT') ? '5 3' : undefined,
      },
    });
    lastOfBranch.set(branch, nodeId);
    if (item.kind === 'CHILD_START') childStartNodeIds.push(nodeId);
  }

  // Hang each child run off a child-start step, in order, or off the root
  let childStartIdx = 0;
  for (const childRun of children) {
    const childNodeId = `child-run-${childRun.runId}`;
    const anchor = childStartNodeIds[childStartIdx++] ?? rootId;
    nodes.push({
      id: childNodeId,
      type: 'varde',
      position: { x: 0, y: 0 },
      data: {
        title: `${childRun.flowName} v${childRun.flowVersion}`,
        subtitle: childRun.businessKey ? `child · ${childRun.businessKey}` : 'Child flow',
        state: childRun.state,
        meta: childRun.runId.slice(0, 12),
        error: childRun.error,
        kind: 'flow',
        runId: childRun.runId,
      },
    });
    edges.push({
      id: `fe-child-${anchor}-${childNodeId}`,
      source: anchor,
      target: childNodeId,
      animated: childRun.state === 'RUNNING' || childRun.state === 'WAITING',
      markerEnd: { type: MarkerType.ArrowClosed, width: 15, height: 15 },
      style: { stroke: 'var(--primary)', strokeWidth: 1.5, strokeDasharray: '4 3' },
    });
  }

  return { nodes, edges };
}
