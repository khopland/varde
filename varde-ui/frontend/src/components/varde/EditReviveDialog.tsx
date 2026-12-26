import { useEffect, useState } from 'react';
import { useMutation } from '@tanstack/react-query';
import { RotateCcw } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { TaskDetail } from '@/api/types';
import { isJson, payloadProblem } from '@/lib/task-actions';
import { tryFormatJson } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';

/** Edits a dead letter's payload and revives it with the new one, which the server checks its handler can read. */
export function EditReviveDialog({
  task,
  open,
  onOpenChange,
  onRevived,
}: {
  task: TaskDetail;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onRevived: (newTaskId: number) => void;
}) {
  const contentType = task.contentType ?? 'json';
  const initial = task.payload == null ? '' : isJson(contentType) ? tryFormatJson(task.payload).formatted : task.payload;
  const [text, setText] = useState(initial);

  useEffect(() => {
    if (open) setText(initial);
  }, [open, initial]);

  const problem = payloadProblem(text, contentType);
  const revive = useMutation({
    mutationFn: () => api.reviveWithPayload(task.id, text, contentType),
    onSuccess: (res) => {
      toast.success(`Task #${task.id} revived as #${res.taskId} with the edited payload`);
      onOpenChange(false);
      onRevived(res.taskId);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>Edit &amp; revive #{task.id}</DialogTitle>
          <DialogDescription>
            Revives the dead letter as a new task with this payload, stored as{' '}
            <span className="font-mono">{contentType}</span>. Its handler has to be able to read it, and the history
            records who did it.
          </DialogDescription>
        </DialogHeader>
        <textarea
          aria-label="Payload"
          value={text}
          onChange={(e) => setText(e.target.value)}
          spellCheck={false}
          rows={14}
          className="w-full rounded-md border border-border bg-muted/20 p-3 font-mono text-[11px] outline-none focus:ring-2 focus:ring-ring"
        />
        {problem && <p className="text-xs text-red-600 dark:text-red-400">{problem}</p>}
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button disabled={problem != null || revive.isPending} onClick={() => revive.mutate()}>
            <RotateCcw className="h-3.5 w-3.5" />
            Revive with this payload
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
