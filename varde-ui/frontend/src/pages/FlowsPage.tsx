import * as React from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { MarkerType, type Edge, type Node } from '@xyflow/react';
import {
  AlertTriangle,
  ArrowUpLeft,
  Ban,
  CheckCircle2,
  ExternalLink,
  GitBranch,
  Play,
  Radio,
  RefreshCw,
  RotateCcw,
  Search,
  Undo2,
  Workflow,
  XCircle,
} from 'lucide-react';
import { api } from '@/api/client';
import type { FlowAction, FlowEvent, FlowRunSummary } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import type { DagNodeData } from '@/lib/dag-layout';
import { formatDurationMs, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DagCanvas } from '@/components/varde/DagCanvas';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';
import { MetricCard } from '@/components/varde/MetricCard';
import { StatusBadge } from '@/components/varde/StatusBadge';

const ACTIVE_STATES = new Set(['RUNNING', 'WAITING', 'COMPENSATING']);
const ATTENTION_STATES = new Set(['FAILED', 'STUCK', 'COMPENSATION_FAILED']);
const TERMINAL_STATES = new Set(['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED']);

function inferEventState(kind: string, status?: string): string {
  const s = (status ?? '').toUpperCase();
  const k = kind.toUpperCase();
  if (s === 'FAILED' || s === 'TIMED_OUT' || k.includes('FAIL') || k.includes('ERROR')) return 'FAILED';
  if (s === 'SKIPPED' || k.includes('CANCEL')) return 'CANCELLED';
  if (k.includes('WAIT') || k.includes('SLEEP') || k.includes('SIGNAL')) return 'WAITING';
  if (s === 'OK' || k.includes('COMPLET') || k.includes('DONE')) return 'COMPLETED';
  return 'RUNNING';
}

function eventKey(ev: { generation: number; branchPath: string; seq: number }): string {
  return `${ev.generation}:${ev.branchPath}:${ev.seq}`;
}

function parentBranchOf(branch: string): string {
  if (!branch || branch === 'comp') return '';
  const slash = branch.lastIndexOf('/');
  return slash > 0 ? branch.slice(0, slash) : '';
}

function runDurationMs(run: FlowRunSummary): number | null {
  const start = Date.parse(run.createdAt);
  const end = Date.parse(run.completedAt ?? run.updatedAt);
  if (Number.isNaN(start) || Number.isNaN(end) || end < start) return null;
  return end - start;
}

function availableActions(state: string): FlowAction[] {
  const s = state.toUpperCase();
  const actions: FlowAction[] = [];
  if (s === 'FAILED' || s === 'STUCK' || s === 'COMPENSATION_FAILED' || s === 'CANCELLED' || s === 'TERMINATED') {
    actions.push('revive');
  }
  if (s === 'FAILED' || s === 'STUCK' || s === 'COMPENSATION_FAILED') {
    actions.push('retry');
  }
  if (TERMINAL_STATES.has(s)) {
    actions.push('rerun');
  }
  if (s === 'RUNNING' || s === 'WAITING') {
    actions.push('cancel');
  }
  if (s === 'RUNNING' || s === 'WAITING' || s === 'COMPENSATING' || s === 'STUCK') {
    actions.push('terminate');
  }
  return actions;
}

const ACTION_META: Record<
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
    description: 'Resume this run from its saved journal without discarding completed steps.',
    needsReason: false,
    variant: 'default',
    icon: Play,
  },
  retry: {
    label: 'Retry failed step',
    description: 'Discard the failed journal entry and re-run from the point of failure.',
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

export function FlowsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const queryClient = useQueryClient();

  const [workflowFilter, setWorkflowFilter] = React.useState('');
  const [stateFilter, setStateFilter] = React.useState('');
  const [businessKeyInput, setBusinessKeyInput] = React.useState('');
  const [selectedRunId, setSelectedRunId] = React.useState<string | null>(null);
  const [generationFilter, setGenerationFilter] = React.useState<string>('all');
  const [branchFilter, setBranchFilter] = React.useState<string>('all');
  const [kindFilter, setKindFilter] = React.useState<string>('all');

  const [confirmAction, setConfirmAction] = React.useState<FlowAction | null>(null);
  const [actionReason, setActionReason] = React.useState('');
  const [feedback, setFeedback] = React.useState<{ ok: boolean; message: string } | null>(null);

  const { data: capabilities } = useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
    staleTime: 60_000,
  });

  const { data: workflowCounts = [] } = useQuery({
    queryKey: ['flow-counts'],
    queryFn: api.flowCounts,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: runs = [], isLoading } = useQuery({
    queryKey: ['flows', workflowFilter, stateFilter, businessKeyInput.trim()],
    queryFn: () =>
      api.flows({
        flowName: workflowFilter || undefined,
        state: stateFilter || undefined,
        businessKey: businessKeyInput.trim() || undefined,
        limit: 100,
      }),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  React.useEffect(() => {
    if (!selectedRunId && runs.length > 0) {
      setSelectedRunId(runs[0].runId);
    }
  }, [selectedRunId, runs]);

  React.useEffect(() => {
    setGenerationFilter('all');
    setBranchFilter('all');
    setKindFilter('all');
    setFeedback(null);
  }, [selectedRunId]);

  const { data: detail } = useQuery({
    queryKey: ['flow-detail', selectedRunId],
    queryFn: () => api.flowDetail(selectedRunId!),
    enabled: Boolean(selectedRunId),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const actionMutation = useMutation({
    mutationFn: ({ runId, action, reason }: { runId: string; action: FlowAction; reason?: string }) =>
      api.flowAction(runId, action, reason),
    onSuccess: (res, vars) => {
      setConfirmAction(null);
      setActionReason('');
      setFeedback({
        ok: res.updated,
        message: res.updated
          ? `${ACTION_META[vars.action].label} applied to run.`
          : `${ACTION_META[vars.action].label} had no effect (run state may have changed).`,
      });
      void queryClient.invalidateQueries({ queryKey: ['flows'] });
      void queryClient.invalidateQueries({ queryKey: ['flow-counts'] });
      void queryClient.invalidateQueries({ queryKey: ['flow-detail', vars.runId] });
    },
    onError: (err) => {
      setConfirmAction(null);
      setFeedback({
        ok: false,
        message: err instanceof Error ? err.message : 'Action failed',
      });
    },
  });

  const kpis = React.useMemo(() => {
    let active = 0;
    let completed = 0;
    let attention = 0;
    let cancelled = 0;
    for (const wf of workflowCounts) {
      for (const [status, count] of Object.entries(wf.counts)) {
        const s = status.toUpperCase();
        if (ACTIVE_STATES.has(s)) active += count;
        else if (s === 'COMPLETED') completed += count;
        else if (ATTENTION_STATES.has(s)) attention += count;
        else if (s === 'CANCELLED' || s === 'TERMINATED') cancelled += count;
      }
    }
    return { active, completed, attention, cancelled };
  }, [workflowCounts]);

  const generations = React.useMemo(() => {
    if (!detail) return [];
    const set = new Set<number>();
    for (const ev of detail.events) set.add(ev.generation);
    return Array.from(set).sort((a, b) => a - b);
  }, [detail]);

  const branches = React.useMemo(() => {
    if (!detail) return [];
    const set = new Set<string>();
    for (const ev of detail.events) set.add(ev.branchPath ?? '');
    return Array.from(set).sort();
  }, [detail]);

  const eventKinds = React.useMemo(() => {
    if (!detail) return [];
    const set = new Set<string>();
    for (const ev of detail.events) set.add(ev.kind);
    return Array.from(set).sort();
  }, [detail]);

  const visibleEvents = React.useMemo<FlowEvent[]>(() => {
    if (!detail) return [];
    return detail.events.filter((ev) => {
      if (generationFilter !== 'all' && String(ev.generation) !== generationFilter) return false;
      if (branchFilter !== 'all' && (ev.branchPath ?? '') !== branchFilter) return false;
      if (kindFilter !== 'all' && ev.kind !== kindFilter) return false;
      return true;
    });
  }, [detail, generationFilter, branchFilter, kindFilter]);

  const flowGraph = React.useMemo(() => {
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
      if (generations.length > 1) subtitleParts.push(`g${ev.generation}`);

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
  }, [detail, generationFilter, generations.length]);

  const stateEntries = detail ? Object.entries(detail.state) : [];
  const canRunFlowActions = Boolean(capabilities?.canMutate && capabilities?.flowAdmin);
  const runActions = detail ? availableActions(detail.run.state) : [];
  const hasFilters = Boolean(workflowFilter || stateFilter || businessKeyInput.trim());

  const triggerAction = (action: FlowAction) => {
    if (!detail) return;
    if (ACTION_META[action].needsReason) {
      setActionReason('');
      setConfirmAction(action);
    } else {
      actionMutation.mutate({ runId: detail.run.runId, action });
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Flows</h1>
          <p className="text-xs text-muted-foreground">
            Durable workflow runs, parallel branches, child runs, saga compensations, and admin controls.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <div className="relative">
            <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
            <Input
              aria-label="Filter by business key"
              placeholder="Business key..."
              value={businessKeyInput}
              onChange={(e) => setBusinessKeyInput(e.target.value)}
              className="h-8 w-44 pl-8 text-xs"
            />
          </div>
          {workflowCounts.length > 0 && (
            <select
              aria-label="Filter workflow name"
              value={workflowFilter}
              onChange={(e) => setWorkflowFilter(e.target.value)}
              className="h-8 rounded-md border border-border bg-card px-2.5 text-xs outline-none focus:ring-2 focus:ring-ring"
            >
              <option value="">All workflows</option>
              {workflowCounts.map((wf) => (
                <option key={wf.workflow} value={wf.workflow}>
                  {wf.workflow}
                </option>
              ))}
            </select>
          )}
          <select
            aria-label="Filter flow state"
            value={stateFilter}
            onChange={(e) => setStateFilter(e.target.value)}
            className="h-8 rounded-md border border-border bg-card px-2.5 text-xs outline-none focus:ring-2 focus:ring-ring"
          >
            <option value="">All states</option>
            <option value="RUNNING">Running</option>
            <option value="WAITING">Waiting</option>
            <option value="COMPENSATING">Compensating</option>
            <option value="COMPLETED">Completed</option>
            <option value="FAILED">Failed</option>
            <option value="STUCK">Stuck</option>
            <option value="COMPENSATION_FAILED">Compensation failed</option>
            <option value="CANCELLED">Cancelled</option>
            <option value="TERMINATED">Terminated</option>
          </select>
          {hasFilters && (
            <Button
              variant="ghost"
              size="sm"
              className="h-8 text-xs"
              onClick={() => {
                setWorkflowFilter('');
                setStateFilter('');
                setBusinessKeyInput('');
              }}
            >
              Clear
            </Button>
          )}
        </div>
      </div>

      {workflowCounts.length > 0 && (
        <div className="space-y-2.5">
          <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <MetricCard
              label="Active"
              value={kpis.active}
              sublabel="Running, waiting, compensating"
              accent="emerald"
              icon={<Workflow className="h-3.5 w-3.5 text-emerald-500" />}
              onClick={() => setStateFilter(stateFilter === 'RUNNING' ? '' : 'RUNNING')}
            />
            <MetricCard
              label="Completed"
              value={kpis.completed}
              sublabel="Finished successfully"
              accent="teal"
              icon={<CheckCircle2 className="h-3.5 w-3.5 text-teal-500" />}
              onClick={() => setStateFilter(stateFilter === 'COMPLETED' ? '' : 'COMPLETED')}
            />
            <MetricCard
              label="Needs attention"
              value={kpis.attention}
              sublabel="Failed, stuck, compensation failed"
              accent="red"
              icon={<AlertTriangle className="h-3.5 w-3.5 text-red-500" />}
              onClick={() => setStateFilter(stateFilter === 'FAILED' ? '' : 'FAILED')}
            />
            <MetricCard
              label="Cancelled / Terminated"
              value={kpis.cancelled}
              sublabel="Stopped by user or ops"
              accent="zinc"
              icon={<Ban className="h-3.5 w-3.5 text-zinc-400" />}
              onClick={() => setStateFilter(stateFilter === 'CANCELLED' ? '' : 'CANCELLED')}
            />
          </div>

          <div className="flex flex-wrap items-center gap-1.5">
            {workflowCounts.map((wf) => {
              const total = Object.values(wf.counts).reduce((a, b) => a + b, 0);
              const attn = Object.entries(wf.counts).reduce(
                (acc, [s, c]) => (ATTENTION_STATES.has(s.toUpperCase()) ? acc + c : acc),
                0,
              );
              const active = workflowFilter === wf.workflow;
              return (
                <button
                  key={wf.workflow}
                  type="button"
                  onClick={() => setWorkflowFilter(active ? '' : wf.workflow)}
                  className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 font-mono text-[11px] transition-colors cursor-pointer ${
                    active
                      ? 'border-primary bg-primary/10 text-primary'
                      : 'border-border bg-card text-muted-foreground hover:bg-muted/50 hover:text-foreground'
                  }`}
                >
                  <span>{wf.workflow}</span>
                  <span className="rounded bg-muted px-1 text-[10px] text-foreground">{total}</span>
                  {attn > 0 && (
                    <span className="rounded bg-red-500/15 px-1 text-[10px] text-red-600 dark:text-red-400">
                      !{attn}
                    </span>
                  )}
                </button>
              );
            })}
          </div>
        </div>
      )}

      <div className="grid gap-4 lg:grid-cols-12">
        <Card className="lg:col-span-4">
          <CardHeader>
            <CardTitle>Workflow runs ({runs.length})</CardTitle>
            <CardDescription>Select a run to inspect its graph, journal, and controls</CardDescription>
          </CardHeader>
          <CardContent className="max-h-[640px] space-y-2 overflow-y-auto">
            {isLoading ? (
              <div className="py-8 text-center text-xs text-muted-foreground">Loading runs...</div>
            ) : runs.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">No workflow runs match the filter.</div>
            ) : (
              runs.map((r) => {
                const active = selectedRunId === r.runId;
                return (
                  <button
                    key={r.runId}
                    type="button"
                    onClick={() => setSelectedRunId(r.runId)}
                    className={`w-full rounded-md border p-3 text-left transition-colors cursor-pointer ${
                      active ? 'border-primary bg-accent/50' : 'border-border bg-muted/20 hover:bg-muted/40'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate font-mono text-xs font-semibold">
                        {r.flowName} <span className="text-muted-foreground">v{r.flowVersion}</span>
                      </span>
                      <StatusBadge state={r.state} showDot={false} />
                    </div>
                    <div className="mt-1 flex items-center justify-between gap-2 font-mono text-[10px] text-muted-foreground">
                      <span className="truncate">{r.businessKey ? `key: ${r.businessKey}` : r.runId}</span>
                      {(r.generation ?? 0) > 0 && (
                        <Badge variant="outline" className="h-4 px-1 text-[9px]">
                          gen {r.generation}
                        </Badge>
                      )}
                    </div>
                    {r.businessKey && (
                      <div className="truncate font-mono text-[10px] text-muted-foreground/70">{r.runId}</div>
                    )}
                    {r.waitingSignal && (
                      <div className="mt-1.5 flex items-center gap-1 font-mono text-[10px] text-amber-600 dark:text-amber-400">
                        <Radio className="h-3 w-3" />
                        awaiting signal: {r.waitingSignal}
                      </div>
                    )}
                    {r.cancelRequested && !TERMINAL_STATES.has(r.state.toUpperCase()) && (
                      <div className="mt-1 font-mono text-[10px] text-amber-600 dark:text-amber-400">
                        cancellation requested
                      </div>
                    )}
                    <div className="mt-1 flex items-center justify-between text-[10px] text-muted-foreground">
                      <span>started {formatRelativeTime(r.createdAt)}</span>
                      {(r.failedActivations ?? 0) > 0 ? (
                        <span className="text-red-500">{r.failedActivations} failed</span>
                      ) : r.wakeAt ? (
                        <span>wake {formatRelativeTime(r.wakeAt)}</span>
                      ) : null}
                    </div>
                  </button>
                );
              })
            )}
          </CardContent>
        </Card>

        <div className="space-y-4 lg:col-span-8">
          {!detail ? (
            <Card>
              <CardContent className="flex h-[540px] items-center justify-center text-xs text-muted-foreground">
                <span className="flex items-center gap-2">
                  <Workflow className="h-4 w-4" />
                  Select a workflow run to inspect.
                </span>
              </CardContent>
            </Card>
          ) : (
            <div className="space-y-3">
              <Card>
                <CardContent className="space-y-3 p-4">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0 space-y-1">
                      {detail.run.parentRunId && (
                        <Button
                          variant="ghost"
                          size="sm"
                          className="-ml-2 h-6 px-2 font-mono text-[11px] text-muted-foreground"
                          onClick={() => setSelectedRunId(detail.run.parentRunId!)}
                        >
                          <ArrowUpLeft className="mr-1 h-3 w-3" />
                          Parent run {detail.run.parentRunId.slice(0, 12)}
                        </Button>
                      )}
                      <div className="flex flex-wrap items-center gap-2">
                        <h2 className="font-mono text-sm font-semibold">
                          {detail.run.flowName}{' '}
                          <span className="text-muted-foreground">v{detail.run.flowVersion}</span>
                        </h2>
                        <StatusBadge state={detail.run.state} />
                        {(detail.run.generation ?? 0) > 0 && (
                          <Badge variant="outline" className="font-mono text-[10px]">
                            gen {detail.run.generation}
                          </Badge>
                        )}
                        {detail.run.businessKey && (
                          <Badge variant="secondary" className="font-mono text-[10px]">
                            key: {detail.run.businessKey}
                          </Badge>
                        )}
                      </div>
                      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px] text-muted-foreground">
                        <span>{detail.run.runId}</span>
                        <span>duration {formatDurationMs(runDurationMs(detail.run))}</span>
                        {(detail.run.failedActivations ?? 0) > 0 && (
                          <span className="text-red-500">
                            {detail.run.failedActivations} failed activation
                            {detail.run.failedActivations === 1 ? '' : 's'}
                          </span>
                        )}
                      </div>
                    </div>

                    {canRunFlowActions && runActions.length > 0 && (
                      <div className="flex flex-wrap items-center gap-1.5">
                        {runActions.map((action) => {
                          const meta = ACTION_META[action];
                          const Icon = meta.icon;
                          return (
                            <Button
                              key={action}
                              size="sm"
                              variant={meta.variant}
                              disabled={actionMutation.isPending}
                              onClick={() => triggerAction(action)}
                              className="h-7 gap-1 px-2.5 text-xs"
                            >
                              <Icon className="h-3 w-3" />
                              {meta.label}
                            </Button>
                          );
                        })}
                      </div>
                    )}
                  </div>

                  {feedback && (
                    <div
                      className={`rounded-md border px-3 py-2 text-xs ${
                        feedback.ok
                          ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300'
                          : 'border-red-500/30 bg-red-500/10 text-red-700 dark:text-red-300'
                      }`}
                    >
                      {feedback.message}
                    </div>
                  )}

                  {detail.run.error && (
                    <div className="space-y-1 rounded-md border border-red-500/30 bg-red-500/5 p-3">
                      <div className="flex items-center gap-1.5 text-xs font-medium text-red-600 dark:text-red-400">
                        <AlertTriangle className="h-3.5 w-3.5" />
                        Run error
                      </div>
                      <JsonCodeBlock value={detail.run.error} maxHeight="max-h-32" />
                    </div>
                  )}
                </CardContent>
              </Card>

              <Tabs defaultValue="graph">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <TabsList>
                    <TabsTrigger value="graph">Execution graph</TabsTrigger>
                    <TabsTrigger value="timeline">Events ({detail.events.length})</TabsTrigger>
                    <TabsTrigger value="children">Children ({detail.children.length})</TabsTrigger>
                    <TabsTrigger value="state">State &amp; signals</TabsTrigger>
                  </TabsList>
                  {generations.length > 1 && (
                    <select
                      aria-label="Filter generation"
                      value={generationFilter}
                      onChange={(e) => setGenerationFilter(e.target.value)}
                      className="h-7 rounded-md border border-border bg-card px-2 font-mono text-[11px] outline-none focus:ring-2 focus:ring-ring"
                    >
                      <option value="all">All generations ({generations.length})</option>
                      {generations.map((g) => (
                        <option key={g} value={String(g)}>
                          Generation {g}
                        </option>
                      ))}
                    </select>
                  )}
                </div>

                <TabsContent value="graph">
                  <DagCanvas
                    rawNodes={flowGraph.nodes}
                    rawEdges={flowGraph.edges}
                    height="h-[460px]"
                    onNodeSelect={(data) => {
                      if (data.taskId != null) {
                        setSelectedTaskId(data.taskId);
                      } else if (data.runId && data.runId !== detail.run.runId) {
                        setSelectedRunId(data.runId);
                      }
                    }}
                  />
                </TabsContent>

                <TabsContent value="timeline" className="space-y-2">
                  {(branches.length > 1 || eventKinds.length > 1) && (
                    <div className="flex flex-wrap items-center gap-2 text-xs">
                      {branches.length > 1 && (
                        <div className="flex flex-wrap items-center gap-1">
                          <GitBranch className="h-3.5 w-3.5 text-muted-foreground" />
                          <button
                            type="button"
                            onClick={() => setBranchFilter('all')}
                            className={`rounded px-2 py-0.5 font-mono text-[11px] cursor-pointer ${
                              branchFilter === 'all' ? 'bg-primary text-primary-foreground' : 'bg-muted text-muted-foreground'
                            }`}
                          >
                            all
                          </button>
                          {branches.map((b) => (
                            <button
                              key={b || 'main'}
                              type="button"
                              onClick={() => setBranchFilter(b)}
                              className={`rounded px-2 py-0.5 font-mono text-[11px] cursor-pointer ${
                                branchFilter === b ? 'bg-primary text-primary-foreground' : 'bg-muted text-muted-foreground'
                              }`}
                            >
                              {b === '' ? 'main' : b === 'comp' ? 'comp (saga)' : b}
                            </button>
                          ))}
                        </div>
                      )}
                      {eventKinds.length > 1 && (
                        <select
                          aria-label="Filter event kind"
                          value={kindFilter}
                          onChange={(e) => setKindFilter(e.target.value)}
                          className="h-7 rounded-md border border-border bg-card px-2 font-mono text-[11px] outline-none"
                        >
                          <option value="all">All kinds</option>
                          {eventKinds.map((k) => (
                            <option key={k} value={k}>
                              {k}
                            </option>
                          ))}
                        </select>
                      )}
                    </div>
                  )}

                  <Card>
                    <CardContent className="divide-y divide-border p-0">
                      {visibleEvents.length === 0 ? (
                        <div className="py-8 text-center text-xs text-muted-foreground">No events match the filter.</div>
                      ) : (
                        visibleEvents.map((ev) => {
                          const isComp = ev.branchPath === 'comp' || ev.kind === 'COMPENSATION';
                          return (
                            <div key={eventKey(ev)} className="flex items-start justify-between gap-3 p-3 text-xs">
                              <div className="min-w-0 flex-1 space-y-1.5">
                                <div className="flex flex-wrap items-center gap-2">
                                  <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                                    {generations.length > 1 ? `g${ev.generation} · ` : ''}#{ev.seq}
                                    {ev.branchPath ? ` (${ev.branchPath})` : ''}
                                  </span>
                                  {isComp && <Undo2 className="h-3 w-3 text-amber-500" />}
                                  <span className="font-mono font-semibold">{ev.kind}</span>
                                  {ev.status && <StatusBadge state={ev.status} showDot={false} />}
                                  {ev.stepName && <span className="font-mono text-primary">{ev.stepName}</span>}
                                  {ev.durationMs != null && (
                                    <span className="font-mono text-[10px] text-muted-foreground">
                                      {formatDurationMs(ev.durationMs)}
                                    </span>
                                  )}
                                  {ev.attempt != null && ev.attempt > 1 && (
                                    <Badge variant="outline" className="h-4 px-1 font-mono text-[10px]">
                                      attempt {ev.attempt}
                                    </Badge>
                                  )}
                                  {ev.taskId != null && (
                                    <Button
                                      variant="ghost"
                                      size="sm"
                                      className="h-5 px-1.5 font-mono text-[10px]"
                                      onClick={() => setSelectedTaskId(ev.taskId!)}
                                    >
                                      Task #{ev.taskId}
                                      <ExternalLink className="h-2.5 w-2.5" />
                                    </Button>
                                  )}
                                  {ev.childRunId && (
                                    <Button
                                      variant="ghost"
                                      size="sm"
                                      className="h-5 px-1.5 font-mono text-[10px]"
                                      onClick={() => setSelectedRunId(ev.childRunId!)}
                                    >
                                      Child {ev.childRunId}
                                      <ExternalLink className="h-2.5 w-2.5" />
                                    </Button>
                                  )}
                                </div>
                                {ev.payloadJson && <JsonCodeBlock value={ev.payloadJson} maxHeight="max-h-28" />}
                                {ev.errorJson && (
                                  <div className="rounded border border-red-500/30 bg-red-500/5 p-2">
                                    <JsonCodeBlock value={ev.errorJson} maxHeight="max-h-28" />
                                  </div>
                                )}
                              </div>
                              <span
                                className="shrink-0 font-mono text-[11px] text-muted-foreground"
                                title={formatTimestamp(ev.createdAt)}
                              >
                                {formatRelativeTime(ev.createdAt)}
                              </span>
                            </div>
                          );
                        })
                      )}
                    </CardContent>
                  </Card>
                </TabsContent>

                <TabsContent value="children">
                  <Card>
                    <CardContent className="divide-y divide-border p-0">
                      {detail.children.length === 0 ? (
                        <div className="py-8 text-center text-xs text-muted-foreground">
                          No child workflow runs spawned by this run.
                        </div>
                      ) : (
                        detail.children.map((child) => (
                          <button
                            key={child.runId}
                            type="button"
                            onClick={() => setSelectedRunId(child.runId)}
                            className="flex w-full items-center justify-between gap-3 p-3 text-left text-xs transition-colors hover:bg-muted/40 cursor-pointer"
                          >
                            <div className="min-w-0 space-y-0.5">
                              <div className="flex items-center gap-2">
                                <span className="font-mono font-semibold">
                                  {child.flowName}{' '}
                                  <span className="text-muted-foreground">v{child.flowVersion}</span>
                                </span>
                                <StatusBadge state={child.state} showDot={false} />
                                {child.businessKey && (
                                  <span className="font-mono text-[10px] text-muted-foreground">
                                    key: {child.businessKey}
                                  </span>
                                )}
                              </div>
                              <div className="truncate font-mono text-[10px] text-muted-foreground">{child.runId}</div>
                            </div>
                            <div className="flex shrink-0 items-center gap-2 font-mono text-[11px] text-muted-foreground">
                              <span>{formatDurationMs(runDurationMs(child))}</span>
                              <ExternalLink className="h-3.5 w-3.5" />
                            </div>
                          </button>
                        ))
                      )}
                    </CardContent>
                  </Card>
                </TabsContent>

                <TabsContent value="state" className="space-y-4">
                  <div className="grid gap-4 md:grid-cols-2">
                    <Card>
                      <CardHeader>
                        <CardTitle>Input</CardTitle>
                      </CardHeader>
                      <CardContent>
                        <JsonCodeBlock value={detail.run.inputJson} emptyLabel="No input" maxHeight="max-h-48" />
                      </CardContent>
                    </Card>
                    <Card>
                      <CardHeader>
                        <CardTitle>Output</CardTitle>
                      </CardHeader>
                      <CardContent>
                        <JsonCodeBlock
                          value={detail.run.outputJson}
                          emptyLabel="Not completed yet"
                          maxHeight="max-h-48"
                        />
                      </CardContent>
                    </Card>
                  </div>

                  <Card>
                    <CardHeader>
                      <CardTitle>Persisted state ({stateEntries.length})</CardTitle>
                    </CardHeader>
                    <CardContent className="space-y-2">
                      {stateEntries.length === 0 ? (
                        <div className="text-xs text-muted-foreground">No state keys stored.</div>
                      ) : (
                        stateEntries.map(([k, v]) => (
                          <div key={k} className="space-y-1">
                            <div className="font-mono text-xs font-medium">{k}</div>
                            <JsonCodeBlock value={v} maxHeight="max-h-28" />
                          </div>
                        ))
                      )}
                    </CardContent>
                  </Card>

                  <Card>
                    <CardHeader>
                      <CardTitle>Signals ({detail.signals.length})</CardTitle>
                    </CardHeader>
                    <CardContent className="space-y-2">
                      {detail.signals.length === 0 ? (
                        <div className="text-xs text-muted-foreground">No signals received.</div>
                      ) : (
                        detail.signals.map((sig) => (
                          <div key={sig.id} className="rounded-md border border-border p-2.5 text-xs">
                            <div className="flex flex-wrap items-center justify-between gap-2">
                              <div className="flex items-center gap-2">
                                <span className="font-mono font-semibold">{sig.name}</span>
                                {sig.dedupKey && (
                                  <span className="font-mono text-[10px] text-muted-foreground">
                                    dedup: {sig.dedupKey}
                                  </span>
                                )}
                              </div>
                              <div className="flex items-center gap-2">
                                {sig.consumedSeq != null && (
                                  <span className="font-mono text-[10px] text-muted-foreground">
                                    seq #{sig.consumedSeq}
                                  </span>
                                )}
                                <StatusBadge state={sig.consumedAt ? 'DONE' : 'PENDING'} showDot={false} />
                              </div>
                            </div>
                            {sig.payloadJson && (
                              <JsonCodeBlock value={sig.payloadJson} className="mt-2" maxHeight="max-h-24" />
                            )}
                          </div>
                        ))
                      )}
                    </CardContent>
                  </Card>
                </TabsContent>
              </Tabs>
            </div>
          )}
        </div>
      </div>

      <Dialog open={confirmAction !== null} onOpenChange={(open) => !open && setConfirmAction(null)}>
        <DialogContent>
          {confirmAction && detail && (
            <>
              <DialogHeader>
                <DialogTitle>
                  {ACTION_META[confirmAction].label} workflow run?
                </DialogTitle>
                <DialogDescription>{ACTION_META[confirmAction].description}</DialogDescription>
              </DialogHeader>
              <div className="space-y-2">
                <div className="font-mono text-xs text-muted-foreground">
                  {detail.run.flowName} · {detail.run.runId}
                </div>
                <Input
                  aria-label="Reason (optional)"
                  placeholder="Optional reason for audit log..."
                  value={actionReason}
                  onChange={(e) => setActionReason(e.target.value)}
                />
              </div>
              <DialogFooter>
                <Button variant="ghost" onClick={() => setConfirmAction(null)}>
                  Keep running
                </Button>
                <Button
                  variant={ACTION_META[confirmAction].variant}
                  disabled={actionMutation.isPending}
                  onClick={() =>
                    actionMutation.mutate({
                      runId: detail.run.runId,
                      action: confirmAction,
                      reason: actionReason,
                    })
                  }
                >
                  Confirm {ACTION_META[confirmAction].label.toLowerCase()}
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
}
