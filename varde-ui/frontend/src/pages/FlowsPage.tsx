import * as React from 'react';
import { useQuery } from '@tanstack/react-query';
import { MarkerType, type Edge, type Node } from '@xyflow/react';
import { ExternalLink, Radio, Workflow } from 'lucide-react';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import type { DagNodeData } from '@/lib/dag-layout';
import { formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DagCanvas } from '@/components/varde/DagCanvas';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';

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

export function FlowsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const [stateFilter, setStateFilter] = React.useState('');
  const [selectedRunId, setSelectedRunId] = React.useState<string | null>(null);

  const { data: runs = [], isLoading } = useQuery({
    queryKey: ['flows', stateFilter],
    queryFn: () => api.flows({ state: stateFilter || undefined, limit: 50 }),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  React.useEffect(() => {
    if (!selectedRunId && runs.length > 0) {
      setSelectedRunId(runs[0].runId);
    }
  }, [selectedRunId, runs]);

  const { data: detail } = useQuery({
    queryKey: ['flow-detail', selectedRunId],
    queryFn: () => api.flowDetail(selectedRunId!),
    enabled: Boolean(selectedRunId),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const flowGraph = React.useMemo(() => {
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
        subtitle: run.runId,
        state: run.state,
        meta: run.waitingSignal ? `waiting: ${run.waitingSignal}` : formatRelativeTime(run.updatedAt),
        error: run.error,
        kind: 'flow',
        runId: run.runId,
      },
    });

    const prevByBranch = new Map<string, string>();
    const mainPrev = (branch: string): string => {
      const existing = prevByBranch.get(branch);
      if (existing) return existing;
      if (branch && prevByBranch.has('')) return prevByBranch.get('')!;
      return rootId;
    };

    for (const ev of events) {
      if (ev.kind === 'FLOW_STARTED') continue;
      const nodeId = `node-${eventKey(ev)}`;
      const evState = inferEventState(ev.kind, ev.status);
      const branch = ev.branchPath ?? '';
      const parentNodeId = mainPrev(branch);

      nodes.push({
        id: nodeId,
        type: 'varde',
        position: { x: 0, y: 0 },
        data: {
          title: ev.stepName ?? ev.kind,
          subtitle: branch ? `${ev.kind} · ${branch}` : ev.kind,
          state: evState,
          meta: ev.taskId ? `task #${ev.taskId}` : formatRelativeTime(ev.createdAt),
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
        style: { stroke: evState === 'FAILED' ? '#ef4444' : 'var(--muted-foreground)', strokeWidth: 1.5 },
      });
      prevByBranch.set(branch, nodeId);

      if (ev.childRunId) {
        const childRun = children.find((c) => c.runId === ev.childRunId);
        const childNodeId = `child-run-${ev.childRunId}`;
        if (!nodes.some((n) => n.id === childNodeId)) {
          nodes.push({
            id: childNodeId,
            type: 'varde',
            position: { x: 0, y: 0 },
            data: {
              title: childRun ? `${childRun.flowName} v${childRun.flowVersion}` : ev.childRunId,
              subtitle: 'Child flow',
              state: childRun?.state ?? 'RUNNING',
              meta: ev.childRunId,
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

    return { nodes, edges };
  }, [detail]);

  const stateEntries = detail ? Object.entries(detail.state) : [];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Flows</h1>
          <p className="text-xs text-muted-foreground">
            Durable workflow runs, step execution graphs, replay events, and signals.
          </p>
        </div>
        <select
          aria-label="Filter flow state"
          value={stateFilter}
          onChange={(e) => setStateFilter(e.target.value)}
          className="h-8 rounded-md border border-border bg-card px-2.5 text-xs outline-none focus:ring-2 focus:ring-ring"
        >
          <option value="">All states</option>
          <option value="RUNNING">Running</option>
          <option value="WAITING">Waiting</option>
          <option value="COMPLETED">Completed</option>
          <option value="FAILED">Failed</option>
          <option value="CANCELLED">Cancelled</option>
          <option value="TERMINATED">Terminated</option>
          <option value="STUCK">Stuck</option>
          <option value="COMPENSATING">Compensating</option>
          <option value="COMPENSATION_FAILED">Compensation failed</option>
        </select>
      </div>

      <div className="grid gap-4 lg:grid-cols-12">
        <Card className="lg:col-span-4">
          <CardHeader>
            <CardTitle>Workflow runs ({runs.length})</CardTitle>
            <CardDescription>Select a run to inspect its execution graph</CardDescription>
          </CardHeader>
          <CardContent className="space-y-2">
            {isLoading ? (
              <div className="py-8 text-center text-xs text-muted-foreground">Loading runs...</div>
            ) : runs.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">No workflow runs recorded.</div>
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
                    <div className="mt-1 truncate font-mono text-[10px] text-muted-foreground">{r.runId}</div>
                    {r.waitingSignal && (
                      <div className="mt-1.5 flex items-center gap-1 font-mono text-[10px] text-amber-600 dark:text-amber-400">
                        <Radio className="h-3 w-3" />
                        awaiting signal: {r.waitingSignal}
                      </div>
                    )}
                    <div className="mt-1 flex items-center justify-between text-[10px] text-muted-foreground">
                      <span>started {formatRelativeTime(r.createdAt)}</span>
                      {r.wakeAt && <span>wake {formatRelativeTime(r.wakeAt)}</span>}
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
              <CardContent className="flex h-[500px] items-center justify-center text-xs text-muted-foreground">
                <span className="flex items-center gap-2">
                  <Workflow className="h-4 w-4" />
                  Select a workflow run to inspect.
                </span>
              </CardContent>
            </Card>
          ) : (
            <Tabs defaultValue="graph">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <TabsList>
                  <TabsTrigger value="graph">Execution graph</TabsTrigger>
                  <TabsTrigger value="timeline">Events ({detail.events.length})</TabsTrigger>
                  <TabsTrigger value="state">State &amp; signals</TabsTrigger>
                </TabsList>
                <div className="flex items-center gap-2 font-mono text-xs text-muted-foreground">
                  <span>{detail.run.runId}</span>
                  <StatusBadge state={detail.run.state} />
                </div>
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

              <TabsContent value="timeline">
                <Card>
                  <CardContent className="divide-y divide-border p-0">
                    {detail.events.map((ev) => (
                      <div key={eventKey(ev)} className="flex items-start justify-between gap-3 p-3 text-xs">
                        <div className="min-w-0 space-y-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                              #{ev.seq}{ev.branchPath ? ` (${ev.branchPath})` : ''}
                            </span>
                            <span className="font-mono font-semibold">{ev.kind}</span>
                            {ev.status && <StatusBadge state={ev.status} showDot={false} />}
                            {ev.stepName && (
                              <span className="font-mono text-primary">{ev.stepName}</span>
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
                          {ev.payloadJson && (
                            <JsonCodeBlock value={ev.payloadJson} maxHeight="max-h-28" />
                          )}
                        </div>
                        <span
                          className="shrink-0 font-mono text-[11px] text-muted-foreground"
                          title={formatTimestamp(ev.createdAt)}
                        >
                          {formatRelativeTime(ev.createdAt)}
                        </span>
                      </div>
                    ))}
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
                      <JsonCodeBlock value={detail.run.outputJson} emptyLabel="Not completed yet" maxHeight="max-h-48" />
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
                          <div className="flex items-center justify-between">
                            <span className="font-mono font-semibold">{sig.name}</span>
                            <StatusBadge state={sig.consumedAt ? 'DONE' : 'PENDING'} showDot={false} />
                          </div>
                          {sig.payloadJson && <JsonCodeBlock value={sig.payloadJson} className="mt-2" maxHeight="max-h-24" />}
                        </div>
                      ))
                    )}
                  </CardContent>
                </Card>
              </TabsContent>
            </Tabs>
          )}
        </div>
      </div>
    </div>
  );
}
