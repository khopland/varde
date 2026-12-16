import * as React from 'react';
import { useNavigate } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Gauge, Layers, Pause, Play, Plus, Search, Trash2 } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { RateLimitEntry } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { formatNumber, formatRelativeTime } from '@/lib/utils';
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
import { StatusBadge } from '@/components/varde/StatusBadge';

export function TopicsPage() {
  const { refreshMs } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [filter, setFilter] = React.useState('');
  const [editingTopic, setEditingTopic] = React.useState<string | null>(null);
  const [ratePerSec, setRatePerSec] = React.useState('25');
  const [burst, setBurst] = React.useState('50');
  const [newKeyByFamily, setNewKeyByFamily] = React.useState<Record<string, string>>({});

  const { data: capabilities } = useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
  });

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

  const { data: families = [] } = useQuery({
    queryKey: ['families'],
    queryFn: api.families,
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 2, 5000) : false,
  });

  const toggleFamilyKey = useMutation({
    mutationFn: async ({ family, key, active }: { family: string; key: string; active: boolean }) => {
      if (active) await api.deactivateFamilyKey(family, key);
      else await api.activateFamilyKey(family, key);
    },
    onSuccess: (_res, vars) => {
      toast.success(vars.active ? `Deactivated ${vars.family}-${vars.key}` : `Activated ${vars.family}-${vars.key}`);
      void queryClient.invalidateQueries({ queryKey: ['families'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const deleteTopic = useMutation({
    mutationFn: (topic: string) => api.deleteTopic(topic),
    onSuccess: (res, topic) => {
      toast.success(`Deleted retired topic ${topic} (${res.outcomes} outcomes purged)`);
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const limitByTopic = React.useMemo(() => {
    const map = new Map<string, RateLimitEntry>();
    for (const rl of rateLimits) map.set(rl.topic, rl);
    return map;
  }, [rateLimits]);

  const togglePause = useMutation({
    mutationFn: ({ topic, paused }: { topic: string; paused: boolean }) =>
      paused ? api.resumeTopic(topic) : api.pauseTopic(topic),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed ${vars.topic}` : `Paused ${vars.topic}`);
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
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
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const clearRateLimit = useMutation({
    mutationFn: (topic: string) => api.clearRateLimit(topic),
    onSuccess: (_res, topic) => {
      toast.success(`Cleared rate limit for ${topic}`);
      setEditingTopic(null);
      void queryClient.invalidateQueries({ queryKey: ['rate-limits'] });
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
          <h1 className="text-lg font-semibold tracking-tight">Topics &amp; rate limits</h1>
          <p className="text-xs text-muted-foreground">Pause/resume queues and tune Postgres token-bucket limits.</p>
        </div>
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
                <TableHead className="text-right">Failed</TableHead>
                <TableHead className="text-right">Done</TableHead>
                <TableHead>Rate limit</TableHead>
                <TableHead>Oldest ready</TableHead>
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
                      <TableCell className="text-right font-mono tabular-nums text-red-500">
                        {formatNumber(t.failed)}
                      </TableCell>
                      <TableCell className="text-right font-mono tabular-nums text-muted-foreground">
                        {formatNumber(t.done)}
                      </TableCell>
                      <TableCell className="font-mono text-[11px]">
                        {rl ? `${rl.ratePerSec}/s (burst ${rl.burst})` : <span className="text-muted-foreground">Unlimited</span>}
                      </TableCell>
                      <TableCell className="text-muted-foreground">{formatRelativeTime(t.oldestReadyAt)}</TableCell>
                      <TableCell className="text-right">
                        <div className="inline-flex items-center gap-1">
                          <Button
                            variant="ghost"
                            size="sm"
                            disabled={!canMutate}
                            onClick={() => openRateLimitDialog(t.topic)}
                          >
                            <Gauge className="h-3.5 w-3.5" />
                            Limit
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
                          {t.ready + t.running + t.retry + t.failed === 0 && (
                            <Button
                              variant="ghost"
                              size="icon"
                              className="h-7 w-7"
                              title="Delete retired topic"
                              disabled={!canMutate || deleteTopic.isPending}
                              onClick={() => deleteTopic.mutate(t.topic)}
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

      {families.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle className="flex items-center gap-2">
              <Layers className="h-4 w-4 text-primary" />
              Topic families ({families.length})
            </CardTitle>
          </CardHeader>
          <CardContent className="space-y-4">
            {families.map((fam) => {
              const draftKey = newKeyByFamily[fam.name] ?? '';
              return (
                <div key={fam.name} className="space-y-2 rounded-md border border-border bg-muted/20 p-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <div className="font-mono text-xs font-semibold">{fam.name}</div>
                      <div className="text-[11px] text-muted-foreground">
                        {fam.activeKeys.length} active key(s)
                      </div>
                    </div>
                    <form
                      onSubmit={(e) => {
                        e.preventDefault();
                        const k = draftKey.trim();
                        if (!k) return;
                        toggleFamilyKey.mutate({ family: fam.name, key: k, active: false });
                        setNewKeyByFamily((prev) => ({ ...prev, [fam.name]: '' }));
                      }}
                      className="flex items-center gap-1.5"
                    >
                      <Input
                        value={draftKey}
                        onChange={(e) => setNewKeyByFamily((prev) => ({ ...prev, [fam.name]: e.target.value }))}
                        placeholder="New key (e.g. 2027)"
                        className="h-7 w-40 font-mono text-xs"
                        disabled={!canMutate}
                      />
                      <Button
                        type="submit"
                        size="sm"
                        variant="outline"
                        className="h-7"
                        disabled={!canMutate || !draftKey.trim() || toggleFamilyKey.isPending}
                      >
                        <Plus className="h-3 w-3" />
                        Activate
                      </Button>
                    </form>
                  </div>
                  <div className="flex flex-wrap gap-2">
                    {fam.keys.map((k) => (
                      <div
                        key={k.key}
                        className="flex items-center gap-2 rounded-md border border-border bg-card px-2.5 py-1 text-xs"
                      >
                        <span className="font-mono font-medium">{k.key}</span>
                        <StatusBadge state={k.active ? 'ACTIVE' : 'PAUSED'} showDot={false} />
                        <Button
                          variant="ghost"
                          size="sm"
                          className="h-6 px-2 text-[11px]"
                          disabled={!canMutate || toggleFamilyKey.isPending}
                          onClick={() => toggleFamilyKey.mutate({ family: fam.name, key: k.key, active: k.active })}
                        >
                          {k.active ? 'Deactivate' : 'Activate'}
                        </Button>
                      </div>
                    ))}
                  </div>
                </div>
              );
            })}
          </CardContent>
        </Card>
      )}

      <Dialog open={editingTopic != null} onOpenChange={(open) => !open && setEditingTopic(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle className="font-mono">Rate limit · {editingTopic}</DialogTitle>
            <DialogDescription>
              Configure Postgres token-bucket throttling for this topic.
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
                  step="0.5"
                  min="0.1"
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
              <Button type="submit" disabled={saveRateLimit.isPending}>
                Save limit
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
