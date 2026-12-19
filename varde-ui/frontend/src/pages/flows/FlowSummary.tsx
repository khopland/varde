import * as React from 'react';
import { AlertTriangle, Ban, CheckCircle2, Workflow } from 'lucide-react';
import type { FlowWorkflowCounts } from '@/api/types';
import { MetricCard } from '@/components/varde/MetricCard';
import { ACTIVE_STATES, ATTENTION_STATES } from './flow-model';

/** Run counts by state over every workflow, and one chip per workflow that filters the runs to it. */
export function FlowSummary({
  workflowCounts,
  workflowFilter,
  setWorkflowFilter,
  stateFilter,
  setStateFilter,
}: {
  workflowCounts: FlowWorkflowCounts[];
  workflowFilter: string;
  setWorkflowFilter: (workflow: string) => void;
  stateFilter: string;
  setStateFilter: (state: string) => void;
}) {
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

  return (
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
  );
}
