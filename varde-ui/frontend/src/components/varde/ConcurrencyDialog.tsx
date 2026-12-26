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
  if (entry.cluster != null) parts.push(`${entry.cluster} in all`);
  return parts.join(', ');
}

/** Changes how many tasks of a topic run at once. Give it a key per topic, as it keeps what is typed. */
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
  const [cluster, setCluster] = React.useState(current?.cluster?.toString() ?? '');

  const done = (message: string) => {
    toast.success(message);
    onClose();
    void queryClient.invalidateQueries({ queryKey: ['concurrencies'] });
    void queryClient.invalidateQueries({ queryKey: ['history'] });
  };

  const save = useMutation({
    mutationFn: () => api.setConcurrency(topic, perNode ? Number(perNode) : undefined, cluster ? Number(cluster) : undefined),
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
            How many tasks run at once, or batches if the handler takes batches. An empty field leaves it to the code. Tasks
            that already run are left to finish.
          </DialogDescription>
        </DialogHeader>
        <form
          onSubmit={(e) => {
            e.preventDefault();
            save.mutate();
          }}
          className="space-y-3"
        >
          <div className="grid grid-cols-2 gap-3">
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
                value={perNode}
                onChange={(e) => setPerNode(e.target.value)}
              />
            </div>
            <div>
              <label htmlFor="concurrency-cluster" className="mb-1 block text-xs font-medium">
                On all nodes together, about
              </label>
              <Input
                id="concurrency-cluster"
                type="number"
                step="1"
                min="1"
                value={cluster}
                onChange={(e) => setCluster(e.target.value)}
              />
            </div>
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
            <Button type="submit" disabled={save.isPending || (!perNode && !cluster)}>
              Save concurrency
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
