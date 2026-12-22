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

/** The execution graph of a run: the run, each journal event under the step it follows, and child runs. */
export function buildFlowGraph(detail: FlowRunDetail): { nodes: Node<DagNodeData>[]; edges: Edge[] } {
  if (!detail) return { nodes: [], edges: [] };
  const { run, events, children } = detail;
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

  for (const ev of events) {
    const nodeId = `node-${ev.seq}`;
    const evState = inferEventState(ev.kind, ev.status);
    const isComp = ev.kind === 'COMPENSATION';
    const branch = isComp ? 'comp' : ev.branchPath;
    const parentNodeId = resolveParent(branch);

    const subtitleParts: string[] = [ev.kind];
    if (branch) subtitleParts.push(isComp ? 'saga comp' : `branch ${branch}`);

    nodes.push({
      id: nodeId,
      type: 'varde',
      position: { x: 0, y: 0 },
      data: {
        title: ev.stepName,
        subtitle: subtitleParts.join(' · '),
        state: evState,
        meta: ev.durationMs ? formatDurationMs(ev.durationMs) : formatRelativeTime(ev.createdAt),
        error: null,
        kind: evState === 'WAITING' ? 'wait' : 'step',
      },
    });
    edges.push({
      id: `fe-${parentNodeId}-${nodeId}`,
      source: parentNodeId,
      target: nodeId,
      animated: evState === 'RUNNING' || evState === 'WAITING',
      markerEnd: { type: MarkerType.ArrowClosed, width: 15, height: 15 },
      style: {
        stroke:
          evState === 'FAILED'
            ? '#ef4444'
            : isComp
              ? '#f59e0b'
              : 'var(--muted-foreground)',
        strokeWidth: 1.5,
        strokeDasharray: isComp ? '5 3' : undefined,
      },
    });
    lastOfBranch.set(branch, nodeId);
    if (ev.kind === 'CHILD_START') childStartNodeIds.push(nodeId);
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
