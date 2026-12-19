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
  if (k.includes('WAIT') || k.includes('SLEEP') || k.includes('SIGNAL')) return 'WAITING';
  if (s === 'OK' || k.includes('COMPLET') || k.includes('DONE')) return 'COMPLETED';
  return 'RUNNING';
}

export function eventKey(ev: { generation: number; branchPath: string; seq: number }): string {
  return `${ev.generation}:${ev.branchPath}:${ev.seq}`;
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
export function buildFlowGraph(
  detail: FlowRunDetail,
  generationFilter: string,
  multiGeneration: boolean,
): { nodes: Node<DagNodeData>[]; edges: Edge[] } {
  if (!detail) return { nodes: [], edges: [] };
  const { run, events, children } = detail;
  const filteredEvents =
    generationFilter === 'all' ? events : events.filter((ev) => String(ev.generation) === generationFilter);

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
      meta: run.waitingSignal
        ? `waiting: ${run.waitingSignal}`
        : (run.generation ?? 0) > 0
          ? `gen ${run.generation}`
          : formatRelativeTime(run.updatedAt),
      error: run.error,
      kind: 'flow',
      runId: run.runId,
    },
  });

  const prevByGenBranch = new Map<string, string>();
  const resolveParent = (gen: number, branch: string): string => {
    const direct = prevByGenBranch.get(`${gen}:${branch}`);
    if (direct) return direct;
    if (branch === 'comp') {
      const mainTail = prevByGenBranch.get(`${gen}:`);
      return mainTail ?? rootId;
    }
    let cur = branch;
    while (cur) {
      cur = parentBranchOf(cur);
      const ancestor = prevByGenBranch.get(`${gen}:${cur}`);
      if (ancestor) return ancestor;
    }
    return rootId;
  };

  const linkedChildIds = new Set<string>();
  const childStartNodeIds: string[] = [];

  for (const ev of filteredEvents) {
    if (ev.kind === 'FLOW_STARTED') continue;
    const nodeId = `node-${eventKey(ev)}`;
    const evState = inferEventState(ev.kind, ev.status);
    const branch = ev.branchPath ?? '';
    const isComp = branch === 'comp' || ev.kind === 'COMPENSATION';
    const parentNodeId = resolveParent(ev.generation, branch);

    const metaParts: string[] = [];
    if (ev.durationMs != null) metaParts.push(formatDurationMs(ev.durationMs));
    if (ev.attempt && ev.attempt > 1) metaParts.push(`attempt ${ev.attempt}`);
    if (ev.taskId != null) metaParts.push(`task #${ev.taskId}`);
    if (metaParts.length === 0) metaParts.push(formatRelativeTime(ev.createdAt));

    const subtitleParts: string[] = [ev.kind];
    if (branch) subtitleParts.push(branch === 'comp' ? 'saga comp' : `branch ${branch}`);
    if (multiGeneration) subtitleParts.push(`g${ev.generation}`);

    nodes.push({
      id: nodeId,
      type: 'varde',
      position: { x: 0, y: 0 },
      data: {
        title: ev.stepName ?? ev.kind,
        subtitle: subtitleParts.join(' · '),
        state: evState,
        meta: metaParts.join(' · '),
        error: ev.errorJson ?? null,
        kind: ev.kind.toUpperCase().includes('WAIT') ? 'wait' : 'step',
        taskId: ev.taskId,
        runId: ev.childRunId,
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
    prevByGenBranch.set(`${ev.generation}:${branch}`, nodeId);

    if (ev.kind === 'CHILD_START' || ev.kind === 'CHILD_FLOW_STARTED') {
      childStartNodeIds.push(nodeId);
    }

    if (ev.childRunId) {
      linkedChildIds.add(ev.childRunId);
      const childRun = children.find((c) => c.runId === ev.childRunId);
      const childNodeId = `child-run-${ev.childRunId}`;
      if (!nodes.some((n) => n.id === childNodeId)) {
        nodes.push({
          id: childNodeId,
          type: 'varde',
          position: { x: 0, y: 0 },
          data: {
            title: childRun ? `${childRun.flowName} v${childRun.flowVersion}` : ev.childRunId,
            subtitle: childRun?.businessKey ? `child · ${childRun.businessKey}` : 'Child flow',
            state: childRun?.state ?? 'RUNNING',
            meta: ev.childRunId,
            error: childRun?.error ?? null,
            kind: 'flow',
            runId: ev.childRunId,
          },
        });
        edges.push({
          id: `fe-child-${nodeId}-${childNodeId}`,
          source: nodeId,
          target: childNodeId,
          animated: childRun?.state === 'RUNNING',
          markerEnd: { type: MarkerType.ArrowClosed, width: 15, height: 15 },
          style: { stroke: 'var(--primary)', strokeWidth: 1.5, strokeDasharray: '4 3' },
        });
      }
    }
  }

  // Link any child runs from detail.children that weren't referenced via ev.childRunId
  let childStartIdx = 0;
  for (const childRun of children) {
    if (linkedChildIds.has(childRun.runId)) continue;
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
