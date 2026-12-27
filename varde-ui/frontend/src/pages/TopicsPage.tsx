import * as React from 'react';
import { useNavigate } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Gauge, History, Layers, Pause, Play, Search, Trash2, type LucideIcon } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useCapabilities } from '@/lib/use-capabilities';
import type { ConcurrencyEntry, RateLimitEntry } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { formatNumber, formatRate } from '@/lib/utils';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from '@/components/ui/sheet';
import { ActionHistory } from '@/components/varde/ActionHistory';
import { ConcurrencyDialog, concurrencyText } from '@/components/varde/ConcurrencyDialog';
import { StatusBadge } from '@/components/varde/StatusBadge';

/** A limit of a topic, which opens the dialog that changes it. */
function LimitButton({
  name,
  value,
  unset,
  icon: Icon,
  disabled,
  onClick,
}: {
  name: string;
  value: string | null;
  unset: string;
  icon: LucideIcon;
  disabled: boolean;
  onClick: () => void;
}) {
  return (
    <Button
      variant="ghost"
      size="sm"
      title={`Change the ${name.toLowerCase()}`}
      aria-label={`${name}: ${value ?? unset}`}
      disabled={disabled}
      onClick={onClick}
      className={`-ml-2 whitespace-nowrap font-mono text-[11px] ${value ? '' : 'text-muted-foreground'}`}
    >
      <Icon className="h-3.5 w-3.5" />
      {value ?? unset}
    </Button>
  );
}

export function TopicsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [filter, setFilter] = React.useState('');
  const [editingTopic, setEditingTopic] = React.useState<string | null>(null);
  const [concurrencyOf, setConcurrencyOf] = React.useState<string | null>(null);
  /** Whose history is shown: a topic's, or with '' that of all of them. */
  const [historyOf, setHistoryOf] = React.useState<string | null>(null);
  const [ratePerSec, setRatePerSec] = React.useState('25');
  const [burst, setBurst] = React.useState('50');

  const { data: capabilities } = useCapabilities();

  const { data: overview, isLoading } = useQuery({
    queryKey: ['overview'],
    queryFn: api.overview,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: rateLimits = [] } = useQuery({
    queryKey: ['rate-limits'],
    queryFn: api.rateLimits,
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 2, 5000) : false,
  });

  const { data: concurrencies = [] } = useQuery({
    queryKey: ['concurrencies'],
    queryFn: api.concurrencies,
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 2, 5000) : false,
  });

  const deleteTopic = useMutation({
    mutationFn: (topic: string) => api.deleteTopic(topic),
    onSuccess: (res, topic) => {
      toast.success(`Deleted retired topic ${topic} (${res.outcomes} outcomes purged)`);
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
      void queryClient.invalidateQueries({ queryKey: ['history'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const limitByTopic = React.useMemo(() => {
    const map = new Map<string, RateLimitEntry>();
    for (const rl of rateLimits) map.set(rl.topic, rl);
    return map;
  }, [rateLimits]);

  const concurrencyByTopic = React.useMemo(
    () => new Map<string, ConcurrencyEntry>(concurrencies.map((c) => [c.topic, c])),
    [concurrencies],
  );

  const togglePause = useMutation({
    mutationFn: ({ topic, paused }: { topic: string; paused: boolean }) =>
      paused ? api.resumeTopic(topic) : api.pauseTopic(topic),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed ${vars.topic}` : `Paused ${vars.topic}`);
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
      void queryClient.invalidateQueries({ queryKey: ['history'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const saveRateLimit = useMutation({
    mutationFn: ({ topic, rate, burstVal }: { topic: string; rate: number; burstVal: number }) =>
      api.setRateLimit(topic, rate, burstVal),
    onSuccess: (_res, vars) => {
      toast.success(`Rate limit updated for ${vars.topic}`);
      setEditingTopic(null);
      void queryClient.invalidateQueries({ queryKey: ['rate-limits'] });
      void queryClient.invalidateQueries({ queryKey: ['history'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const clearRateLimit = useMutation({
    mutationFn: (topic: string) => api.clearRateLimit(topic),
    onSuccess: (_res, topic) => {
      toast.success(`Cleared rate limit for ${topic}`);
      setEditingTopic(null);
      void queryClient.invalidateQueries({ queryKey: ['rate-limits'] });
      void queryClient.invalidateQueries({ queryKey: ['history'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const topics = (overview?.topics ?? []).filter(
    (t) => !filter.trim() || t.topic.toLowerCase().includes(filter.trim().toLowerCase()),
  );

  const openRateLimitDialog = (topic: string) => {
    const existing = limitByTopic.get(topic);
    setRatePerSec(existing ? String(existing.ratePerSec) : '25');
    setBurst(existing ? String(existing.burst) : '50');
    setEditingTopic(topic);
  };

  const canMutate = capabilities?.canMutate ?? false;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Topics &amp; limits</h1>
          <p className="text-xs text-muted-foreground">Pause and resume queues, and change how many tasks run at once and how often.</p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={() => setHistoryOf('')}>
            <History className="h-3.5 w-3.5" />
            Who did what
          </Button>
          <div className="relative w-64">
            <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
            <Input
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
              placeholder="Filter topics..."
              className="pl-8 text-xs"
            />
          </div>
        </div>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Queues ({topics.length})</CardTitle>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Topic</TableHead>
                <TableHead>Status</TableHead>
                <TableHead className="text-right">Ready</TableHead>
                <TableHead className="text-right">Running</TableHead>
                <TableHead className="text-right">Retry</TableHead>
                <TableHead className="text-right">Suspended</TableHead>
                <TableHead className="text-right">Failed</TableHead>
                <TableHead>Concurrency</TableHead>
                <TableHead>Rate limit</TableHead>
                <TableHead className="text-right">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading ? (
                <TableRow>
                  <TableCell colSpan={10} className="py-8 text-center text-muted-foreground">
                    Loading topics...
                  </TableCell>
                </TableRow>
              ) : topics.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={10} className="py-8 text-center text-muted-foreground">
                    No matching topics.
                  </TableCell>
                </TableRow>
              ) : (
                topics.map((t) => {
                  const rl = limitByTopic.get(t.topic);
                  return (
                    <TableRow key={t.topic}>
                      <TableCell>
                        <button
                          type="button"
                          onClick={() => void navigate({ to: '/tasks', search: { topic: t.topic } as never })}
                          className="font-mono font-medium text-foreground hover:text-primary cursor-pointer"
                        >
                          {t.topic}
                        </button>
                      </TableCell>
                      <TableCell>
                        <StatusBadge state={t.paused ? 'PAUSED' : 'ACTIVE'} />
                      </TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.ready)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.running)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.retry)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums">
                        {t.suspended > 0 ? (
                          <button
                            type="button"
                            title="Show suspended tasks"
                            onClick={() =>
                              void navigate({ to: '/tasks', search: { topic: t.topic, state: 'SUSPENDED' } as never })
                            }
                            className="text-violet-600 hover:underline dark:text-violet-400 cursor-pointer"
                          >
                            {formatNumber(t.suspended)}
                          </button>
                        ) : (
                          formatNumber(0)
                        )}
                      </TableCell>
                      <TableCell className="text-right font-mono tabular-nums text-red-500">
                        {formatNumber(t.failed)}
                      </TableCell>
                      <TableCell>
                        <LimitButton
                          name="Concurrency"
                          value={concurrencyText(concurrencyByTopic.get(t.topic))}
                          unset="From code"
                          icon={Layers}
                          disabled={!canMutate}
                          onClick={() => setConcurrencyOf(t.topic)}
                        />
                      </TableCell>
                      <TableCell>
                        <LimitButton
                          name="Rate limit"
                          value={rl ? `${formatRate(rl.ratePerSec)} (burst ${rl.burst})` : null}
                          unset="From code"
                          icon={Gauge}
                          disabled={!canMutate}
                          onClick={() => openRateLimitDialog(t.topic)}
                        />
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button variant="ghost" size="sm" onClick={() => setHistoryOf(t.topic)}>
                            <History className="h-3.5 w-3.5" />
                            History
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            disabled={!canMutate || togglePause.isPending}
                            onClick={() => togglePause.mutate({ topic: t.topic, paused: t.paused })}
                          >
                            {t.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                            {t.paused ? 'Resume' : 'Pause'}
                          </Button>
                          {t.ready + t.running + t.retry + t.suspended + t.failed === 0 && (
                            <Button
                              variant="ghost"
                              size="icon"
                              className="h-7 w-7"
                              title="Delete retired topic"
                              disabled={!canMutate || deleteTopic.isPending}
                              onClick={() => {
                                if (window.confirm(`Delete the topic ${t.topic}, and the history of its tasks?`)) {
                                  deleteTopic.mutate(t.topic);
                                }
                              }}
                            >
                              <Trash2 className="h-3.5 w-3.5 text-red-500" />
                            </Button>
                          )}
                        </div>
                      </TableCell>
                    </TableRow>
                  );
                })
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <Sheet open={historyOf != null} onOpenChange={(open) => !open && setHistoryOf(null)}>
        <SheetContent>
          <SheetHeader>
            <SheetTitle className={historyOf ? 'font-mono' : undefined}>{historyOf || 'All topics'}</SheetTitle>
            <SheetDescription>What was done by hand, and by whom. Latest first.</SheetDescription>
          </SheetHeader>
          <div className="flex-1 overflow-y-auto px-5 py-4">
            <ActionHistory
              topic={historyOf || undefined}
              onOpenTask={(taskId) => {
                setHistoryOf(null);
                setSelectedTaskId(taskId);
              }}
            />
          </div>
        </SheetContent>
      </Sheet>

      {concurrencyOf != null && (
        <ConcurrencyDialog
          key={concurrencyOf}
          topic={concurrencyOf}
          current={concurrencyByTopic.get(concurrencyOf)}
          onClose={() => setConcurrencyOf(null)}
        />
      )}

      <Dialog open={editingTopic != null} onOpenChange={(open) => !open && setEditingTopic(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle className="font-mono">Rate limit · {editingTopic}</DialogTitle>
            <DialogDescription>
              How many tasks all nodes together start, instead of what the code says. Only holds for a topic whose nodes
              have a RateLimit. They follow within seconds.
            </DialogDescription>
          </DialogHeader>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              if (!editingTopic) return;
              saveRateLimit.mutate({
                topic: editingTopic,
                rate: Number(ratePerSec),
                burstVal: Number(burst),
              });
            }}
            className="space-y-3"
          >
            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="mb-1 block text-xs font-medium">Rate per second</label>
                <Input
                  type="number"
                  step="any"
                  min="0"
                  value={ratePerSec}
                  onChange={(e) => setRatePerSec(e.target.value)}
                  required
                />
              </div>
              <div>
                <label className="mb-1 block text-xs font-medium">Burst capacity</label>
                <Input
                  type="number"
                  step="1"
                  min="1"
                  value={burst}
                  onChange={(e) => setBurst(e.target.value)}
                  required
                />
              </div>
            </div>
            <DialogFooter>
              {editingTopic && limitByTopic.has(editingTopic) && (
                <Button
                  type="button"
                  variant="destructive"
                  className="mr-auto"
                  disabled={clearRateLimit.isPending}
                  onClick={() => clearRateLimit.mutate(editingTopic)}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                  Clear limit
                </Button>
              )}
              <Button type="button" variant="outline" onClick={() => setEditingTopic(null)}>
                Cancel
              </Button>
              <Button type="submit" disabled={saveRateLimit.isPending || !(Number(ratePerSec) > 0)}>
                Save limit
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
