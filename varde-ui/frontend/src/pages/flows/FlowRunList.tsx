import type { FlowRunSummary } from '@/api/types';
import { formatRelativeTime } from '@/lib/utils';
import { Radio } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { TERMINAL_STATES } from './flow-model';

/** The runs that match the filters, newest first; selecting one shows it beside the list. */
export function FlowRunList({
  runs,
  isLoading,
  selectedRunId,
  setSelectedRunId,
}: {
  runs: FlowRunSummary[];
  isLoading: boolean;
  selectedRunId: string | null;
  setSelectedRunId: (runId: string) => void;
}) {
  return (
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
  );
}
