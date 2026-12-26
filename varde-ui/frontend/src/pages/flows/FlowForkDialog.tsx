import * as React from 'react';
import { AlertTriangle, CheckCircle2, GitFork, Play } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { FlowForkPreview, FlowRunDetail, FlowTimeTravelRequest } from '@/api/types';
import { canResetRun } from '@/lib/flow-actions';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import type { TimelineItem } from './flow-model';

export function FlowForkDialog({
  open,
  onOpenChange,
  item,
  detail,
  onForked,
  onPatched,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  item: TimelineItem;
  detail: FlowRunDetail;
  onForked: (newRunId: string) => void;
  onPatched: () => void;
}) {
  const canPatchInPlace = canResetRun(detail.run.state);
  const [mode, setMode] = React.useState<'fork' | 'patch'>('fork');
  const [payloadText, setPayloadText] = React.useState(() => item.payloadJson ?? '');
  const [newBusinessKey, setNewBusinessKey] = React.useState('');
  const [reason, setReason] = React.useState('');
  const [reexecuteUndone, setReexecuteUndone] = React.useState(false);
  const [preview, setPreview] = React.useState<FlowForkPreview | null>(null);
  const [previewError, setPreviewError] = React.useState<string | null>(null);
  const [busy, setBusy] = React.useState(false);

  React.useEffect(() => {
    if (open) {
      setMode('fork');
      setPayloadText(item.payloadJson ?? '');
      setNewBusinessKey('');
      setReason('');
      setReexecuteUndone(false);
      setPreview(null);
      setPreviewError(null);
    }
  }, [open, item.stepPath, item.payloadJson]);

  const buildRequest = (): FlowTimeTravelRequest => {
    const trimmed = payloadText.trim();
    const stepOverrides =
      trimmed.length > 0
        ? { [item.stepPath]: { contentType: 'json', text: trimmed } }
        : undefined;
    return {
      inPlace: mode === 'patch',
      newBusinessKey: mode === 'fork' && newBusinessKey.trim() ? newBusinessKey.trim() : undefined,
      rewindToStep: stepOverrides ? undefined : item.stepPath,
      stepOverrides,
      expectedRevision: detail.run.revision,
      compensationPolicy: reexecuteUndone ? 'REEXECUTE_UNDONE' : 'REJECT',
      reason: reason.trim() || undefined,
    };
  };

  const runPreview = async () => {
    setBusy(true);
    setPreviewError(null);
    try {
      const res = await api.flowForkPreview(detail.run.runId, buildRequest());
      setPreview(res);
    } catch (err) {
      setPreview(null);
      setPreviewError(err instanceof Error ? err.message : 'Preview failed');
    } finally {
      setBusy(false);
    }
  };

  const runSubmit = async () => {
    setBusy(true);
    setPreviewError(null);
    try {
      const req = buildRequest();
      if (mode === 'fork') {
        const res = await api.flowFork(detail.run.runId, req);
        toast.success(`Forked into new run ${res.businessKey}`);
        onOpenChange(false);
        onForked(res.runId);
      } else {
        const res = await api.flowPatchResume(detail.run.runId, req);
        toast.success(`Patched and resumed run (rev ${res.newRevision})`);
        onOpenChange(false);
        onPatched();
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Operation failed';
      setPreviewError(msg);
      toast.error(msg);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle className="font-mono text-sm">
            Time-travel from step {item.stepPath}
          </DialogTitle>
          <DialogDescription className="text-xs">
            Edit this step&apos;s recorded JSON output (or leave empty to rewind before it) and either fork into a new
            run or patch and resume in place. Steps after {item.stepPath} will be re-evaluated.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-3 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              size="sm"
              variant={mode === 'fork' ? 'default' : 'outline'}
              className="h-7 gap-1 text-xs"
              onClick={() => {
                setMode('fork');
                setPreview(null);
              }}
            >
              <GitFork className="h-3 w-3" />
              Fork as new run (safest)
            </Button>
            <Button
              type="button"
              size="sm"
              variant={mode === 'patch' ? 'default' : 'outline'}
              className="h-7 gap-1 text-xs"
              disabled={!canPatchInPlace}
              title={
                canPatchInPlace
                  ? 'Rewrite this run in place under revision fencing'
                  : 'In-place patch requires a STUCK or terminal run'
              }
              onClick={() => {
                setMode('patch');
                setPreview(null);
              }}
            >
              <Play className="h-3 w-3" />
              Patch &amp; resume in place
            </Button>
          </div>

          {mode === 'fork' && (
            <div className="space-y-1">
              <label className="font-medium text-muted-foreground" htmlFor="fork-bkey">
                New business key (optional)
              </label>
              <Input
                id="fork-bkey"
                placeholder={`${detail.run.businessKey ?? 'run'}#fork-...`}
                value={newBusinessKey}
                onChange={(e) => setNewBusinessKey(e.target.value)}
                className="h-8 font-mono text-xs"
              />
            </div>
          )}

          <div className="space-y-1">
            <label className="font-medium text-muted-foreground" htmlFor="fork-payload">
              Patched JSON output for <span className="font-mono">{item.stepPath}</span>
            </label>
            <textarea
              id="fork-payload"
              rows={7}
              value={payloadText}
              onChange={(e) => {
                setPayloadText(e.target.value);
                setPreview(null);
              }}
              placeholder="Leave empty to rewind and re-execute this step, or enter valid JSON to replace its output"
              className="w-full rounded-md border border-border bg-background p-2 font-mono text-xs outline-none focus:ring-2 focus:ring-ring"
            />
          </div>

          <div className="grid gap-2 md:grid-cols-2">
            <div className="space-y-1">
              <label className="font-medium text-muted-foreground" htmlFor="fork-reason">
                Reason (recorded in audit history)
              </label>
              <Input
                id="fork-reason"
                placeholder="e.g. manual credit override"
                value={reason}
                onChange={(e) => setReason(e.target.value)}
                className="h-8 text-xs"
              />
            </div>
            <label className="flex items-center gap-2 self-end pb-1.5 text-xs text-muted-foreground">
              <input
                type="checkbox"
                checked={reexecuteUndone}
                onChange={(e) => {
                  setReexecuteUndone(e.target.checked);
                  setPreview(null);
                }}
              />
              Re-execute already-compensated steps
            </label>
          </div>

          {previewError && (
            <div className="rounded-md border border-red-500/40 bg-red-500/10 p-2.5 font-mono text-[11px] text-red-600 dark:text-red-400">
              {previewError}
            </div>
          )}

          {preview && (
            <div
              className={
                preview.valid
                  ? 'space-y-1.5 rounded-md border border-emerald-500/40 bg-emerald-500/5 p-2.5'
                  : 'space-y-1.5 rounded-md border border-amber-500/40 bg-amber-500/5 p-2.5'
              }
            >
              <div className="flex items-center gap-1.5 font-medium">
                {preview.valid ? (
                  <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600" />
                ) : (
                  <AlertTriangle className="h-3.5 w-3.5 text-amber-600" />
                )}
                {preview.valid ? 'Preview passed codec & replay checks' : 'Preview reported warnings'}
              </div>
              <div className="font-mono text-[11px] text-muted-foreground">
                Kept: {preview.keptSteps.length ? preview.keptSteps.join(', ') : 'none'} · Dropped:{' '}
                {preview.droppedSteps.length ? preview.droppedSteps.join(', ') : 'none'}
              </div>
              {preview.warnings.length > 0 && (
                <ul className="list-disc pl-4 font-mono text-[11px] text-amber-700 dark:text-amber-300">
                  {preview.warnings.map((w, i) => (
                    <li key={i}>{w}</li>
                  ))}
                </ul>
              )}
            </div>
          )}
        </div>

        <DialogFooter className="gap-2">
          <Button type="button" variant="outline" size="sm" disabled={busy} onClick={() => void runPreview()}>
            Preview &amp; validate
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={busy || (preview != null && !preview.valid)}
            onClick={() => void runSubmit()}
          >
            {mode === 'fork' ? 'Fork run' : 'Patch & resume'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
