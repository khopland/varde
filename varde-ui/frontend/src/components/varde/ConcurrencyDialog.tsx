import * as React from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { ConcurrencyEntry } from '@/api/types';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';

/** What is set for a topic in a few words, or null if its nodes go by their code. */
export function concurrencyText(entry: ConcurrencyEntry | undefined): string | null {
  if (!entry) return null;
  const parts: string[] = [];
  if (entry.perNode != null) parts.push(`${entry.perNode} per node`);
  if (entry.globalMax != null) parts.push(`${entry.globalMax} global`);
  if (entry.batchSize != null) parts.push(`batch ${entry.batchSize}`);
  return parts.length > 0 ? parts.join(', ') : null;
}

/** Changes a topic's runtime concurrency and claim batch size. Give it a key per topic, as it keeps what is typed. */
export function ConcurrencyDialog({
  topic,
  current,
  onClose,
}: {
  topic: string;
  current: ConcurrencyEntry | undefined;
  onClose: () => void;
}) {
  const queryClient = useQueryClient();
  const [perNode, setPerNode] = React.useState(current?.perNode?.toString() ?? '');
  const [globalMax, setGlobalMax] = React.useState(current?.globalMax?.toString() ?? '');
  const [batchSize, setBatchSize] = React.useState(current?.batchSize?.toString() ?? '');

  const done = (message: string) => {
    toast.success(message);
    onClose();
    void queryClient.invalidateQueries({ queryKey: ['concurrencies'] });
    void queryClient.invalidateQueries({ queryKey: ['history'] });
  };

  const hasValue = Boolean(perNode.trim() || globalMax.trim() || batchSize.trim());

  const save = useMutation({
    mutationFn: () =>
      api.setConcurrency(topic, {
        perNode: perNode.trim() ? Number(perNode) : null,
        globalMax: globalMax.trim() ? Number(globalMax) : null,
        batchSize: batchSize.trim() ? Number(batchSize) : null,
      }),
    onSuccess: () => done(`Concurrency changed for ${topic}. Nodes follow within seconds`),
    onError: (err: Error) => toast.error(err.message),
  });

  const clear = useMutation({
    mutationFn: () => api.clearConcurrency(topic),
    onSuccess: () => done(`${topic} goes back to the concurrency in the code`),
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle className="font-mono">Concurrency · {topic}</DialogTitle>
          <DialogDescription>
            Override per-node concurrency, cluster-wide global max, and/or claim batch size without a deploy.
            Leave any field blank to use what the code says. Tasks that already run are left to finish.
          </DialogDescription>
        </DialogHeader>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            save.mutate();
          }}
          className="space-y-3"
        >
          <div>
            <label htmlFor="concurrency-per-node" className="mb-1 block text-xs font-medium">
              On each node, at most
            </label>
            <Input
              id="concurrency-per-node"
              type="number"
              step="1"
              min="1"
              max="10000"
              placeholder="From code"
              value={perNode}
              onChange={(e) => setPerNode(e.target.value)}
            />
          </div>
          <div>
            <label htmlFor="concurrency-global-max" className="mb-1 block text-xs font-medium">
              Across all nodes, at most
            </label>
            <Input
              id="concurrency-global-max"
              type="number"
              step="1"
              min="1"
              max="1000000"
              placeholder="From code"
              value={globalMax}
              onChange={(e) => setGlobalMax(e.target.value)}
            />
          </div>
          <div>
            <label htmlFor="concurrency-batch-size" className="mb-1 block text-xs font-medium">
              Claim batch size
            </label>
            <Input
              id="concurrency-batch-size"
              type="number"
              step="1"
              min="1"
              max="10000"
              placeholder="From code"
              value={batchSize}
              onChange={(e) => setBatchSize(e.target.value)}
            />
          </div>
          <DialogFooter>
            {current && (
              <Button
                type="button"
                variant="destructive"
                className="mr-auto"
                disabled={clear.isPending}
                onClick={() => clear.mutate()}
              >
                <Trash2 className="h-3.5 w-3.5" />
                Back to the code
              </Button>
            )}
            <Button type="button" variant="outline" onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit" disabled={save.isPending || !hasValue}>
              Save concurrency
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
