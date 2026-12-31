import { useMutation } from '@tanstack/react-query';
import { FileCheck2 } from 'lucide-react';
import { api } from '@/api/client';
import { summarizeDecodeChecks } from '@/lib/task-actions';
import { Button } from '@/components/ui/button';

/**
 * Tries whether the payloads of a topic's dead letters decode as the type that this node knows the topic by, without
 * changing anything, so that an operator sees before a bulk revive which would only fail again.
 */
export function DecodeCheckPanel({
  topic,
  errorSignature,
  onSelectTask,
}: {
  topic: string;
  errorSignature?: string;
  onSelectTask?: (id: number) => void;
}) {
  const check = useMutation({ mutationFn: () => api.decodeCheck(topic, 500, errorSignature) });
  const summary = check.data ? summarizeDecodeChecks(check.data) : null;

  return (
    <div className="space-y-2 rounded-md border border-border bg-muted/20 p-3 text-xs">
      <div className="flex items-center justify-between gap-2">
        <span className="text-muted-foreground">Do the payloads still decode? This changes nothing.</span>
        <Button size="sm" variant="outline" disabled={check.isPending} onClick={() => check.mutate()}>
          <FileCheck2 className="h-3.5 w-3.5" />
          {check.isPending ? 'Checking...' : 'Check payloads'}
        </Button>
      </div>
      {check.error && (
        <p className="text-red-600 dark:text-red-400">
          {check.error.message === 'unknown_codec'
            ? 'This node does not know this topic, so it cannot tell.'
            : check.error.message}
        </p>
      )}
      {summary && (
        <div className="space-y-1">
          <div className="font-medium">
            {summary.decoding} of {summary.checked} decode
            {summary.checked === 500 ? ' (the first 500 checked)' : ''}
          </div>
          {summary.failing.length > 0 && (
            <ul className="max-h-40 space-y-1 overflow-y-auto font-mono text-[11px] text-red-700 dark:text-red-300">
              {summary.failing.map((f) => (
                <li key={f.taskId}>
                  <button
                    type="button"
                    className="text-primary hover:underline cursor-pointer"
                    onClick={() => onSelectTask?.(f.taskId)}
                  >
                    #{f.taskId}
                  </button>{' '}
                  {f.error ?? 'does not decode'}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}
