import * as React from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Ban } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { BatchSummary } from '@/api/types';
import { useCapabilities } from '@/lib/use-capabilities';
import { useAppContext } from '@/lib/app-context';
import { formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { StatusBadge } from '@/components/varde/StatusBadge';

/** How far a batch has come: finished members over all members. */
function progress(b: BatchSummary): string {
  if (b.total === 0) return '—';
  return `${Math.floor(((b.total - b.pending) * 100) / b.total)}%`;
}

function isRunning(b: BatchSummary): boolean {
  return b.state === 'OPEN' || b.state === 'SEALED';
}

export function BatchesPage() {
  const { refreshMs } = useAppContext();
  const queryClient = useQueryClient();
  const { data: capabilities } = useCapabilities();
  const [runningOnly, setRunningOnly] = React.useState(false);

  const { data: batches = [], isLoading } = useQuery({
    queryKey: ['batches', runningOnly],
    queryFn: () => api.batches(runningOnly),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const cancelBatch = useMutation({
    mutationFn: (batchId: number) => api.cancelBatch(batchId),
    onSuccess: (res, batchId) => {
      if (res.cancelled) {
        toast.success(`Cancelled batch ${batchId}`);
      } else {
        toast.info(`Batch ${batchId} had already finished`);
      }
      void queryClient.invalidateQueries({ queryKey: ['batches'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold tracking-tight">Batches</h1>
        <p className="text-xs text-muted-foreground">
          Fan-in batches: each pushes its onComplete task once every member has finished.
        </p>
      </div>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle>{runningOnly ? 'Running batches' : 'All batches'} ({batches.length})</CardTitle>
            <CardDescription>Newest first. Finished batches are kept for the batch retention.</CardDescription>
          </div>
          <Button variant="outline" size="sm" onClick={() => setRunningOnly((v) => !v)}>
            {runningOnly ? 'Show all' : 'Running only'}
          </Button>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Batch</TableHead>
                <TableHead>State</TableHead>
                <TableHead className="text-right">Done</TableHead>
                <TableHead className="text-right">Pending</TableHead>
                <TableHead className="text-right">Succeeded</TableHead>
                <TableHead className="text-right">Dead</TableHead>
                <TableHead className="text-right">Cancelled</TableHead>
                <TableHead className="text-right">Filtered</TableHead>
                <TableHead className="text-right">Expired</TableHead>
                <TableHead>onComplete</TableHead>
                <TableHead>Created</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading ? (
                <TableRow>
                  <TableCell colSpan={12} className="py-8 text-center text-muted-foreground">
                    Loading batches...
                  </TableCell>
                </TableRow>
              ) : batches.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={12} className="py-8 text-center text-muted-foreground">
                    No batches.
                  </TableCell>
                </TableRow>
              ) : (
                batches.map((b) => (
                  <TableRow key={b.batchId}>
                    <TableCell>
                      <div className="font-mono font-medium">{b.name}</div>
                      <div className="font-mono text-[11px] text-muted-foreground">
                        #{b.batchId}
                        {b.key ? ` · ${b.key}` : ''}
                      </div>
                    </TableCell>
                    <TableCell>
                      <StatusBadge state={b.state} />
                    </TableCell>
                    <TableCell className="text-right font-mono" title={`${b.total - b.pending} of ${b.total}`}>
                      {progress(b)}
                    </TableCell>
                    <TableCell className="text-right font-mono">{b.pending}</TableCell>
                    <TableCell className="text-right font-mono">{b.succeeded}</TableCell>
                    <TableCell className="text-right font-mono">{b.deadLettered}</TableCell>
                    <TableCell className="text-right font-mono">{b.cancelled}</TableCell>
                    <TableCell className="text-right font-mono">{b.filtered}</TableCell>
                    <TableCell className="text-right font-mono">{b.expired}</TableCell>
                    <TableCell className="font-mono text-[11px]">
                      {b.onCompleteTopic ? `${b.onCompleteTopic} / ${b.onCompleteIdentifier ?? ''}` : '—'}
                    </TableCell>
                    <TableCell className="font-mono text-[11px]" title={formatTimestamp(b.createdAt)}>
                      {formatRelativeTime(b.createdAt)}
                    </TableCell>
                    <TableCell className="text-right">
                      {isRunning(b) && (
                        <Button
                          variant="ghost"
                          size="sm"
                          disabled={!canMutate || cancelBatch.isPending}
                          onClick={() => {
                            if (window.confirm(`Cancel batch ${b.name} (#${b.batchId})?`)) {
                              cancelBatch.mutate(b.batchId);
                            }
                          }}
                        >
                          <Ban className="h-3.5 w-3.5" />
                          Cancel
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
