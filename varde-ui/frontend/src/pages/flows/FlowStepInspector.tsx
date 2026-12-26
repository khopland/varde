import * as React from 'react';
import { AlertTriangle, GitFork, History, Radio } from 'lucide-react';
import type { FlowRunDetail } from '@/api/types';
import { canResetRun, isResettableStep } from '@/lib/flow-actions';
import { formatDurationMs, formatTimestamp } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { FlowForkDialog } from './FlowForkDialog';
import type { TimelineItem } from './flow-model';

/**
 * One step of a run: what it read, what it stored or the error it ended with, and a way to reset the run to it. Steps read
 * the run's input, the signal they waited for, and what earlier steps stored.
 */
export function FlowStepInspector({
  item,
  detail,
  canMutate,
  seesPayloads,
  onResetToStep,
  onForked,
  onPatched,
}: {
  item: TimelineItem;
  detail: FlowRunDetail;
  canMutate: boolean;
  seesPayloads?: boolean;
  onResetToStep: (stepPath: string) => void;
  onForked?: (newRunId: string) => void;
  onPatched?: () => void;
}) {
  const [forkOpen, setForkOpen] = React.useState(false);
  const signals = detail.signals.filter((s) => s.consumedStepPath === item.stepPath);
  const resettable = isResettableStep(item.kind, item.stepPath);
  const runEnded = canResetRun(detail.run.state);
  const patched = detail.replay?.patches[item.stepPath];

  return (
    <div className="space-y-3 rounded-md border border-border bg-card p-3 text-xs" data-testid="flow-step-inspector">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0 space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-mono text-sm font-semibold">{item.name}</span>
            <StatusBadge state={item.state} showDot={false} />
            <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
              {item.kind === 'NEXT' ? 'not done yet' : item.kind}
            </span>
            {patched !== undefined && (
              <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground">
                patch: {patched ? 'new steps' : 'steps from before'}
              </span>
            )}
          </div>
          <div className="flex flex-wrap gap-x-3 gap-y-0.5 font-mono text-[11px] text-muted-foreground">
            <span>path {item.stepPath || '—'}</span>
            {item.source && <span>at {item.source}</span>}
            {item.durationMs ? <span>took {formatDurationMs(item.durationMs)}</span> : null}
            {item.createdAt && <span>{formatTimestamp(item.createdAt)}</span>}
            {item.frontier && <span className="text-primary">the run goes on here</span>}
          </div>
        </div>
        {canMutate && resettable && (
          <div className="flex flex-wrap items-center gap-1.5">
            {seesPayloads && (
              <Button
                size="sm"
                variant="outline"
                className="h-7 gap-1 px-2.5 text-xs"
                title="Edit this step's output and fork into a new run or patch in place"
                onClick={() => setForkOpen(true)}
              >
                <GitFork className="h-3 w-3" />
                Edit &amp; fork
              </Button>
            )}
            <Button
              size="sm"
              variant="outline"
              className="h-7 gap-1 px-2.5 text-xs"
              disabled={!runEnded}
              title={
                runEnded
                  ? 'Reopen the run as if it had done only the steps before this one'
                  : 'Only a run that has ended or is stuck can be reset: cancel or terminate it first'
              }
              onClick={() => onResetToStep(item.stepPath)}
            >
              <History className="h-3 w-3" />
              Reset to this step
            </Button>
          </div>
        )}
      </div>

      {canMutate && seesPayloads && resettable && (
        <FlowForkDialog
          open={forkOpen}
          onOpenChange={setForkOpen}
          item={item}
          detail={detail}
          onForked={(newRunId) => onForked?.(newRunId)}
          onPatched={() => onPatched?.()}
        />
      )}

      {item.error && (
        <div className="space-y-1 rounded-md border border-red-500/30 bg-red-500/5 p-2.5">
          <div className="flex items-center gap-1.5 font-medium text-red-600 dark:text-red-400">
            <AlertTriangle className="h-3.5 w-3.5" />
            The run ended here
          </div>
          <JsonCodeBlock value={item.error} maxHeight="max-h-40" />
        </div>
      )}

      <div className="grid gap-3 md:grid-cols-2">
        <div className="space-y-1.5">
          <div className="font-medium text-muted-foreground">Input</div>
          {signals.length > 0 ? (
            signals.map((s) => (
              <div key={s.id} className="space-y-1">
                <div className="flex items-center gap-1.5 font-mono text-[11px]">
                  <Radio className="h-3 w-3 text-muted-foreground" />
                  signal {s.name}
                  {s.dedupKey && <span className="text-muted-foreground">· dedup {s.dedupKey}</span>}
                </div>
                <JsonCodeBlock value={s.payloadJson} emptyLabel="No payload" maxHeight="max-h-40" />
              </div>
            ))
          ) : (
            <JsonCodeBlock value={detail.run.inputJson} emptyLabel="No input" maxHeight="max-h-40" />
          )}
        </div>
        <div className="space-y-1.5">
          <div className="font-medium text-muted-foreground">{item.isCompensation ? 'Undo' : 'Output'}</div>
          <JsonCodeBlock
            value={item.payloadJson}
            emptyLabel={item.frontier && !item.createdAt ? 'Not done yet' : 'Nothing stored'}
            maxHeight="max-h-40"
          />
        </div>
      </div>
    </div>
  );
}
