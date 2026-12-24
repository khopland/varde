import * as React from 'react';
import type { FlowRunDetail, FlowSignalRequest } from '@/api/types';
import { signalPayloadError } from '@/lib/flow-actions';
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

/** A form for a signal to a run: its name, a JSON payload and a deduplication key. */
export function FlowSignalDialog({
  open,
  onOpenChange,
  detail,
  pending,
  onSend,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  detail: FlowRunDetail;
  pending: boolean;
  onSend: (signal: FlowSignalRequest) => void;
}) {
  const [name, setName] = React.useState(detail.signalNames[0] ?? '');
  const [payloadJson, setPayloadJson] = React.useState('');
  const [dedupKey, setDedupKey] = React.useState('');

  // Start over each time it opens, and not when the run's details are fetched again while it is open
  const firstName = detail.signalNames[0] ?? '';
  React.useEffect(() => {
    if (open) {
      setName(firstName);
      setPayloadJson('');
      setDedupKey('');
    }
  }, [open, detail.run.runId, firstName]);

  const payloadError = signalPayloadError(payloadJson);
  const canSend = name.trim() !== '' && payloadError === null && !pending;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Send a signal</DialogTitle>
          <DialogDescription>
            The run keeps it until a step that waits for it takes it. The server reads the payload as the signal&apos;s
            class; with a deduplication key, a second signal with the same key is dropped.
          </DialogDescription>
        </DialogHeader>
        <form
          className="space-y-3"
          onSubmit={(e) => {
            e.preventDefault();
            if (canSend) onSend({ name: name.trim(), payloadJson, dedupKey: dedupKey.trim() || undefined });
          }}
        >
          <div className="font-mono text-xs text-muted-foreground">
            {detail.run.flowName} · {detail.run.runId}
          </div>
          <label className="block space-y-1 text-xs">
            <span className="font-medium">Signal</span>
            {detail.signalNames.length > 0 ? (
              <select
                aria-label="Signal name"
                value={name}
                onChange={(e) => setName(e.target.value)}
                className="h-8 w-full rounded-md border border-border bg-card px-2.5 font-mono text-xs outline-none focus:ring-2 focus:ring-ring"
              >
                {detail.signalNames.map((n) => (
                  <option key={n} value={n}>
                    {n}
                  </option>
                ))}
              </select>
            ) : (
              <Input
                aria-label="Signal name"
                placeholder="The signal's name"
                value={name}
                onChange={(e) => setName(e.target.value)}
                className="font-mono text-xs"
              />
            )}
          </label>
          <label className="block space-y-1 text-xs">
            <span className="font-medium">Payload (JSON)</span>
            <textarea
              aria-label="Signal payload"
              placeholder='{"approvedBy": "ann"} — empty for none'
              value={payloadJson}
              onChange={(e) => setPayloadJson(e.target.value)}
              rows={6}
              spellCheck={false}
              className="w-full rounded-md border border-input bg-background px-2.5 py-1.5 font-mono text-xs shadow-2xs placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            />
            {payloadError && <span className="text-red-600 dark:text-red-400">{payloadError}</span>}
          </label>
          <label className="block space-y-1 text-xs">
            <span className="font-medium">Deduplication key (optional)</span>
            <Input
              aria-label="Deduplication key"
              placeholder="e.g. a ticket or webhook id"
              value={dedupKey}
              onChange={(e) => setDedupKey(e.target.value)}
              className="font-mono text-xs"
            />
          </label>
          <DialogFooter>
            <Button type="button" variant="ghost" onClick={() => onOpenChange(false)}>
              Close
            </Button>
            <Button type="submit" disabled={!canSend}>
              Send signal
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
