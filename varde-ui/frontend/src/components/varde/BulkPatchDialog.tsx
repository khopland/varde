import * as React from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Eye, Wrench } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { PatchPreview } from '@/api/types';
import { formatNumber } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';

const DEFAULT_PATCH = JSON.stringify(
  [{ op: 'set_if_absent', path: '/currency', value: 'USD' }],
  null,
  2,
);

const RATE_PRESETS: Array<{ value: string; label: string }> = [
  { value: '', label: 'Immediate' },
  { value: '10', label: '10 / sec' },
  { value: '50', label: '50 / sec' },
  { value: '100', label: '100 / sec' },
];

export function BulkPatchDialog({
  open,
  onOpenChange,
  topic,
  errorSignature,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  topic: string;
  errorSignature?: string;
}) {
  const queryClient = useQueryClient();
  const [patchText, setPatchText] = React.useState(DEFAULT_PATCH);
  const [mode, setMode] = React.useState<'SKIP_INVALID' | 'ABORT_BATCH'>('SKIP_INVALID');
  const [ratePerSec, setRatePerSec] = React.useState('50');
  const [preview, setPreview] = React.useState<PatchPreview | null>(null);

  React.useEffect(() => {
    if (!open) {
      setPreview(null);
    }
  }, [open]);

  const runPreview = useMutation({
    mutationFn: () =>
      api.previewDeadLetterPatch(topic, patchText, {
        errorSignature: errorSignature || undefined,
        limit: 200,
      }),
    onSuccess: (res) => setPreview(res),
    onError: (err: Error) => toast.error(err.message),
  });

  const runRevive = useMutation({
    mutationFn: () =>
      api.reviveDeadLettersWithPatch(topic, patchText, {
        errorSignature: errorSignature || undefined,
        mode,
        ratePerSecond: ratePerSec ? Number(ratePerSec) : undefined,
        limit: 200,
      }),
    onSuccess: (res) => {
      if (res.revived > 0) {
        toast.success(
          `Patched & revived ${formatNumber(res.revived)} task(s)` +
            (res.skippedTaskIds.length > 0 ? ` (${res.skippedTaskIds.length} skipped)` : ''),
        );
      } else {
        toast.warning(`Revived 0 tasks (${res.skippedTaskIds.length} invalid/skipped)`);
      }
      onOpenChange(false);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
      void queryClient.invalidateQueries({ queryKey: ['dead-letter-groups'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Wrench className="h-4 w-4 text-primary" />
            Bulk JSON Patch &amp; Revive
          </DialogTitle>
          <DialogDescription>
            Apply an RFC 6902 JSON Patch (plus <code className="font-mono">set_if_absent</code>) to dead letters on{' '}
            <span className="font-mono">{topic}</span>
            {errorSignature ? (
              <>
                {' '}
                matching <span className="font-mono">{errorSignature}</span>
              </>
            ) : null}
            , validate each payload against this node&apos;s codec, and revive up to 200 tasks per batch.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-3 text-xs">
          <div>
            <label htmlFor="bulk-patch-json" className="mb-1 block font-medium">
              Patch operations (JSON array)
            </label>
            <textarea
              id="bulk-patch-json"
              value={patchText}
              onChange={(e) => {
                setPatchText(e.target.value);
                setPreview(null);
              }}
              rows={6}
              spellCheck={false}
              className="w-full rounded-md border border-border bg-muted/30 p-2 font-mono text-xs outline-none focus:ring-2 focus:ring-ring"
            />
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap items-center gap-3">
              <label className="flex items-center gap-1.5">
                <span className="text-muted-foreground">On invalid:</span>
                <select
                  value={mode}
                  onChange={(e) => setMode(e.target.value as 'SKIP_INVALID' | 'ABORT_BATCH')}
                  className="h-7 rounded border border-border bg-card px-2 text-xs"
                >
                  <option value="SKIP_INVALID">Skip invalid</option>
                  <option value="ABORT_BATCH">Abort batch</option>
                </select>
              </label>

              <label className="flex items-center gap-1.5">
                <span className="text-muted-foreground">Revive rate:</span>
                <select
                  value={ratePerSec}
                  onChange={(e) => setRatePerSec(e.target.value)}
                  className="h-7 rounded border border-border bg-card px-2 text-xs"
                >
                  {RATE_PRESETS.map((r) => (
                    <option key={r.value || 'imm'} value={r.value}>
                      {r.label}
                    </option>
                  ))}
                </select>
              </label>
            </div>

            <Button size="sm" variant="outline" disabled={runPreview.isPending} onClick={() => runPreview.mutate()}>
              <Eye className="h-3.5 w-3.5" />
              {runPreview.isPending ? 'Validating...' : 'Preview & validate codec'}
            </Button>
          </div>

          {preview && (
            <div className="space-y-2 rounded-md border border-border bg-muted/20 p-3">
              <div className="flex flex-wrap items-center gap-3 font-medium">
                <span>Inspected: {preview.inspected}</span>
                <span className="text-emerald-600 dark:text-emerald-400">Valid: {preview.valid}</span>
                <span className="text-red-600 dark:text-red-400">Invalid: {preview.invalid}</span>
                {preview.skippedNonJson > 0 && (
                  <span className="text-amber-600 dark:text-amber-400">Non-JSON: {preview.skippedNonJson}</span>
                )}
              </div>
              {preview.samples.length > 0 && (
                <div className="max-h-52 space-y-1.5 overflow-y-auto font-mono text-[11px]">
                  {preview.samples.slice(0, 10).map((s) => (
                    <div key={s.taskId} className="rounded border border-border/60 bg-card p-2">
                      <div className="flex items-center justify-between">
                        <span className="font-semibold">#{s.taskId}</span>
                        {s.error ? (
                          <span className="text-red-600 dark:text-red-400">{s.error}</span>
                        ) : (
                          <span className="text-emerald-600 dark:text-emerald-400">OK</span>
                        )}
                      </div>
                      {s.beforeJson && (
                        <div className="mt-1 truncate text-muted-foreground">- {s.beforeJson}</div>
                      )}
                      {s.afterJson && (
                        <div className="truncate text-foreground">+ {s.afterJson}</div>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button
            disabled={!preview || preview.valid === 0 || (mode === 'ABORT_BATCH' && (preview.invalid > 0 || preview.skippedNonJson > 0)) || runRevive.isPending}
            onClick={() => runRevive.mutate()}
          >
            Patch &amp; revive ({preview?.valid ?? 0})
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
