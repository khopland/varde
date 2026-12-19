import * as React from 'react';
import { ExternalLink, GitBranch, Undo2 } from 'lucide-react';
import type { FlowEvent, FlowRunDetail } from '@/api/types';
import { formatDurationMs, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DagCanvas } from '@/components/varde/DagCanvas';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { buildFlowGraph, eventKey, runDurationMs } from './flow-model';

/**
 * A run's execution graph, journal, children, and state and signals. Its filters start over for each run: give it
 * the run id as its key.
 */
export function FlowRunTabs({
  detail,
  setSelectedRunId,
  setSelectedTaskId,
}: {
  detail: FlowRunDetail;
  setSelectedRunId: (runId: string) => void;
  setSelectedTaskId: (taskId: number) => void;
}) {
  const [generationFilter, setGenerationFilter] = React.useState<string>('all');
  const [branchFilter, setBranchFilter] = React.useState<string>('all');
  const [kindFilter, setKindFilter] = React.useState<string>('all');

  const generations = React.useMemo(() => {
    const set = new Set<number>();
    for (const ev of detail.events) set.add(ev.generation);
    return Array.from(set).sort((a, b) => a - b);
  }, [detail]);

  const branches = React.useMemo(() => {
    const set = new Set<string>();
    for (const ev of detail.events) set.add(ev.branchPath ?? '');
    return Array.from(set).sort();
  }, [detail]);

  const eventKinds = React.useMemo(() => {
    const set = new Set<string>();
    for (const ev of detail.events) set.add(ev.kind);
    return Array.from(set).sort();
  }, [detail]);

  const visibleEvents = React.useMemo<FlowEvent[]>(() => {
    return detail.events.filter((ev) => {
      if (generationFilter !== 'all' && String(ev.generation) !== generationFilter) return false;
      if (branchFilter !== 'all' && (ev.branchPath ?? '') !== branchFilter) return false;
      if (kindFilter !== 'all' && ev.kind !== kindFilter) return false;
      return true;
    });
  }, [detail, generationFilter, branchFilter, kindFilter]);

  const flowGraph = React.useMemo(
    () => buildFlowGraph(detail, generationFilter, generations.length > 1),
    [detail, generationFilter, generations.length],
  );
  const stateEntries = Object.entries(detail.state);

  return (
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
  );
}
