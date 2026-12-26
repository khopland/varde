import * as React from 'react';
import { ExternalLink, GitBranch, Undo2 } from 'lucide-react';
import type { FlowRunDetail } from '@/api/types';
import { cn, formatDurationMs, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DagCanvas } from '@/components/varde/DagCanvas';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { buildFlowGraph, buildTimeline, runDurationMs, type TimelineItem } from './flow-model';
import { FlowStepInspector } from './FlowStepInspector';

/**
 * A run's execution graph, timeline of steps, children, and state and signals. A step chosen in the graph or the timeline
 * opens in an inspector. Its filters start over for each run: give it the run id as its key.
 */
export function FlowRunTabs({
  detail,
  setSelectedRunId,
  setSelectedTaskId,
  canMutate,
  seesPayloads,
  onResetToStep,
  onForked,
  onPatched,
}: {
  detail: FlowRunDetail;
  setSelectedRunId: (runId: string) => void;
  setSelectedTaskId: (taskId: number) => void;
  canMutate: boolean;
  seesPayloads?: boolean;
  onResetToStep: (stepPath: string) => void;
  onForked?: (newRunId: string) => void;
  onPatched?: () => void;
}) {
  const [branchFilter, setBranchFilter] = React.useState<string>('all');
  const [kindFilter, setKindFilter] = React.useState<string>('all');

  const timeline = React.useMemo(() => buildTimeline(detail), [detail]);
  // The step the run ended at, if it ended at one, else none
  const [selectedKey, setSelectedKey] = React.useState<string | null>(
    () => timeline.find((item) => item.error)?.key ?? null,
  );
  const selected = timeline.find((item) => item.key === selectedKey) ?? null;

  const branches = React.useMemo(() => {
    const set = new Set<string>();
    for (const item of timeline) set.add(item.branchPath);
    return Array.from(set).sort();
  }, [timeline]);

  const eventKinds = React.useMemo(() => {
    const set = new Set<string>();
    for (const item of timeline) set.add(item.kind);
    return Array.from(set).sort();
  }, [timeline]);

  const visibleItems = React.useMemo<TimelineItem[]>(() => {
    return timeline.filter((item) => {
      if (branchFilter !== 'all' && item.branchPath !== branchFilter) return false;
      if (kindFilter !== 'all' && item.kind !== kindFilter) return false;
      return true;
    });
  }, [timeline, branchFilter, kindFilter]);

  const flowGraph = React.useMemo(() => buildFlowGraph(detail), [detail]);
  const stateEntries = Object.entries(detail.state);

  const inspector = (item: TimelineItem) => (
    <FlowStepInspector
      item={item}
      detail={detail}
      canMutate={canMutate}
      seesPayloads={seesPayloads}
      onResetToStep={onResetToStep}
      onForked={onForked}
      onPatched={onPatched}
    />
  );

  return (
        <Tabs defaultValue="graph">
          <TabsList>
            <TabsTrigger value="graph">Execution graph</TabsTrigger>
            <TabsTrigger value="timeline">Timeline ({timeline.length})</TabsTrigger>
            <TabsTrigger value="children">Children ({detail.children.length})</TabsTrigger>
            <TabsTrigger value="state">State &amp; signals</TabsTrigger>
          </TabsList>

          <TabsContent value="graph" className="space-y-3">
            <DagCanvas
              rawNodes={flowGraph.nodes}
              rawEdges={flowGraph.edges}
              height="h-[460px]"
              onNodeSelect={(data) => {
                if (data.stepKey) {
                  setSelectedKey(data.stepKey);
                } else if (data.taskId != null) {
                  setSelectedTaskId(data.taskId);
                } else if (data.runId && data.runId !== detail.run.runId) {
                  setSelectedRunId(data.runId);
                }
              }}
            />
            {selected ? (
              inspector(selected)
            ) : (
              <div className="rounded-md border border-dashed border-border px-3 py-2 text-xs text-muted-foreground">
                Choose a step to see what it read and stored.
              </div>
            )}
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
              <CardContent className="p-3">
                {visibleItems.length === 0 ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">No steps match the filter.</div>
                ) : (
                  <ol className="relative space-y-1 border-l border-border pl-4">
                    {visibleItems.map((item) => {
                      const open = item.key === selectedKey;
                      return (
                        <li key={item.key} className="relative">
                          <span
                            className={cn(
                              'absolute -left-[21px] top-3 h-2.5 w-2.5 rounded-full border-2 border-card',
                              item.state === 'FAILED'
                                ? 'bg-red-500'
                                : item.isCompensation
                                  ? 'bg-amber-500'
                                  : item.frontier
                                    ? 'bg-primary'
                                    : item.state === 'WAITING'
                                      ? 'bg-amber-400'
                                      : 'bg-teal-500',
                            )}
                          />
                          <button
                            type="button"
                            aria-expanded={open}
                            onClick={() => setSelectedKey(open ? null : item.key)}
                            className={cn(
                              'flex w-full cursor-pointer items-start justify-between gap-3 rounded-md px-2 py-2 text-left text-xs transition-colors hover:bg-muted/40',
                              open && 'bg-muted/40',
                            )}
                          >
                            <div className="flex min-w-0 flex-wrap items-center gap-2">
                              {item.isCompensation && <Undo2 className="h-3 w-3 text-amber-500" />}
                              <span className="font-mono font-semibold text-primary">{item.name}</span>
                              <StatusBadge state={item.state} showDot={false} />
                              <span className="font-mono text-[10px] text-muted-foreground">
                                {item.kind === 'NEXT' ? 'resumes here' : item.kind}
                                {item.branchPath ? ` · ${item.branchPath}` : ''}
                              </span>
                              {item.note && (
                                <span className="font-mono text-[10px] text-muted-foreground">{item.note}</span>
                              )}
                              {Boolean(item.durationMs) && (
                                <span className="font-mono text-[10px] text-muted-foreground">
                                  {formatDurationMs(item.durationMs)}
                                </span>
                              )}
                              {item.error && (
                                <span className="truncate font-mono text-[10px] text-red-500">{item.error}</span>
                              )}
                            </div>
                            {item.createdAt && (
                              <span
                                className="shrink-0 font-mono text-[11px] text-muted-foreground"
                                title={formatTimestamp(item.createdAt)}
                              >
                                {formatRelativeTime(item.createdAt)}
                              </span>
                            )}
                          </button>
                          {open && <div className="pb-2 pl-2 pt-1">{inspector(item)}</div>}
                        </li>
                      );
                    })}
                  </ol>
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
                          {sig.consumedStepPath && (
                            <span className="font-mono text-[10px] text-muted-foreground">
                              by {sig.consumedStepPath}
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
