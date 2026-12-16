import * as React from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, Pause, Play, Radio } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import { formatNumber, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { StatusBadge } from '@/components/varde/StatusBadge';

export function FeedsPage() {
  const { refreshMs } = useAppContext();
  const queryClient = useQueryClient();
  const [selectedFeed, setSelectedFeed] = React.useState<string | null>(null);

  const { data: capabilities } = useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
  });

  const { data: feeds = [], isLoading } = useQuery({
    queryKey: ['feeds'],
    queryFn: api.feeds,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  React.useEffect(() => {
    if (!selectedFeed && feeds.length > 0) {
      setSelectedFeed(feeds[0].name);
    }
  }, [selectedFeed, feeds]);

  const { data: detail } = useQuery({
    queryKey: ['feed-detail', selectedFeed],
    queryFn: () => api.feedDetail(selectedFeed!),
    enabled: Boolean(selectedFeed),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const togglePause = useMutation({
    mutationFn: ({ name, paused }: { name: string; paused: boolean }) =>
      paused ? api.resumeFeed(name) : api.pauseFeed(name),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed feed ${vars.name}` : `Paused feed ${vars.name}`);
      void queryClient.invalidateQueries({ queryKey: ['feeds'] });
      void queryClient.invalidateQueries({ queryKey: ['feed-detail', vars.name] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold tracking-tight">Feeds</h1>
        <p className="text-xs text-muted-foreground">
          Monitor feed partition leases, cursor progression, errors, and replays.
        </p>
      </div>

      <div className="grid gap-4 lg:grid-cols-12">
        <Card className="lg:col-span-4">
          <CardHeader>
            <CardTitle>Registered feeds ({feeds.length})</CardTitle>
            <CardDescription>Select a feed to inspect partitions and history</CardDescription>
          </CardHeader>
          <CardContent className="space-y-2">
            {isLoading ? (
              <div className="py-8 text-center text-xs text-muted-foreground">Loading feeds...</div>
            ) : feeds.length === 0 ? (
              <div className="py-8 text-center text-xs text-muted-foreground">No feeds registered.</div>
            ) : (
              feeds.map((f) => {
                const active = selectedFeed === f.name;
                return (
                  <button
                    key={f.name}
                    type="button"
                    onClick={() => setSelectedFeed(f.name)}
                    className={`w-full rounded-md border p-3 text-left transition-colors cursor-pointer ${
                      active ? 'border-primary bg-accent/50' : 'border-border bg-muted/20 hover:bg-muted/40'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate font-mono text-xs font-semibold">{f.name}</span>
                      <StatusBadge state={f.paused ? 'PAUSED' : 'ACTIVE'} showDot={false} />
                    </div>
                    <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px] text-muted-foreground tabular-nums">
                      <span>
                        {f.activeLeases}/{f.partitionCount} leases
                      </span>
                      <span>{formatNumber(f.totalProcessed)} items</span>
                      {f.errorCount > 0 && (
                        <span className="flex items-center gap-1 text-red-500">
                          <AlertTriangle className="h-3 w-3" />
                          {f.errorCount} err
                        </span>
                      )}
                    </div>
                  </button>
                );
              })
            )}
          </CardContent>
        </Card>

        <div className="space-y-4 lg:col-span-8">
          {!detail ? (
            <Card>
              <CardContent className="flex h-[420px] items-center justify-center text-xs text-muted-foreground">
                <span className="flex items-center gap-2">
                  <Radio className="h-4 w-4" />
                  Select a feed to inspect partitions.
                </span>
              </CardContent>
            </Card>
          ) : (
            <>
              <Card>
                <CardHeader className="flex-row items-center justify-between space-y-0">
                  <div>
                    <CardTitle className="flex items-center gap-2 font-mono">
                      {detail.name}
                      <StatusBadge state={detail.paused ? 'PAUSED' : 'ACTIVE'} />
                    </CardTitle>
                    <CardDescription>
                      {detail.partitions.length} partition(s) · {detail.replays.length} replay(s)
                    </CardDescription>
                  </div>
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canMutate || togglePause.isPending}
                    onClick={() => togglePause.mutate({ name: detail.name, paused: detail.paused })}
                  >
                    {detail.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                    {detail.paused ? 'Resume feed' : 'Pause feed'}
                  </Button>
                </CardHeader>
              </Card>

              <Tabs defaultValue="partitions">
                <TabsList>
                  <TabsTrigger value="partitions">Partitions ({detail.partitions.length})</TabsTrigger>
                  <TabsTrigger value="replays">Replays ({detail.replays.length})</TabsTrigger>
                  <TabsTrigger value="history">Cursor history ({detail.history.length})</TabsTrigger>
                </TabsList>

                <TabsContent value="partitions">
                  <Card>
                    <CardContent className="p-0">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Partition</TableHead>
                            <TableHead>Cursor</TableHead>
                            <TableHead>Lease owner</TableHead>
                            <TableHead className="text-right">Processed</TableHead>
                            <TableHead>Errors</TableHead>
                            <TableHead>Next poll</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.partitions.map((p) => (
                            <TableRow key={p.partitionKey}>
                              <TableCell className="font-mono font-medium">{p.partitionKey}</TableCell>
                              <TableCell className="max-w-[180px] truncate font-mono text-[11px]" title={p.cursor}>
                                {p.cursor || '—'}
                              </TableCell>
                              <TableCell>
                                <div className="flex items-center gap-1.5">
                                  <StatusBadge state={p.leaseActive ? 'LIVE' : 'STALE'} showDot={false} />
                                  <span className="font-mono text-[11px] text-muted-foreground">
                                    {p.ownerNode ?? '—'}
                                  </span>
                                </div>
                              </TableCell>
                              <TableCell className="text-right font-mono tabular-nums">
                                {formatNumber(p.itemsProcessed)}
                              </TableCell>
                              <TableCell className="max-w-xs">
                                {p.consecutiveErrors > 0 ? (
                                  <div>
                                    <span className="font-mono text-red-500">{p.consecutiveErrors} consecutive</span>
                                    {p.lastError && (
                                      <p className="truncate font-mono text-[10px] text-red-500/80" title={p.lastError}>
                                        {p.lastError}
                                      </p>
                                    )}
                                  </div>
                                ) : (
                                  <span className="text-muted-foreground">0</span>
                                )}
                              </TableCell>
                              <TableCell className="font-mono text-[11px] text-muted-foreground">
                                {formatRelativeTime(p.nextPollAt)}
                              </TableCell>
                            </TableRow>
                          ))}
                        </TableBody>
                      </Table>
                    </CardContent>
                  </Card>
                </TabsContent>

                <TabsContent value="replays">
                  <Card>
                    <CardContent className="p-0">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>ID</TableHead>
                            <TableHead>Partition</TableHead>
                            <TableHead>Range</TableHead>
                            <TableHead>State</TableHead>
                            <TableHead className="text-right">Replayed</TableHead>
                            <TableHead>Created</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.replays.length === 0 ? (
                            <TableRow>
                              <TableCell colSpan={6} className="py-8 text-center text-muted-foreground">
                                No replays recorded for this feed.
                              </TableCell>
                            </TableRow>
                          ) : (
                            detail.replays.map((r) => (
                              <TableRow key={r.id}>
                                <TableCell className="font-mono">#{r.id}</TableCell>
                                <TableCell className="font-mono">{r.partitionKey}</TableCell>
                                <TableCell className="font-mono text-[11px]">
                                  {r.fromCursor} → {r.toCursor ?? 'latest'}
                                </TableCell>
                                <TableCell>
                                  <StatusBadge state={r.state} />
                                </TableCell>
                                <TableCell className="text-right font-mono tabular-nums">
                                  {formatNumber(r.itemsReplayed)}
                                </TableCell>
                                <TableCell className="font-mono text-[11px] text-muted-foreground">
                                  {formatRelativeTime(r.createdAt)}
                                </TableCell>
                              </TableRow>
                            ))
                          )}
                        </TableBody>
                      </Table>
                    </CardContent>
                  </Card>
                </TabsContent>

                <TabsContent value="history">
                  <Card>
                    <CardContent className="p-0">
                      <Table>
                        <TableHeader>
                          <TableRow>
                            <TableHead>Partition</TableHead>
                            <TableHead>Cursor</TableHead>
                            <TableHead className="text-right">Items</TableHead>
                            <TableHead>Recorded</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.history.length === 0 ? (
                            <TableRow>
                              <TableCell colSpan={4} className="py-8 text-center text-muted-foreground">
                                No cursor history entries yet.
                              </TableCell>
                            </TableRow>
                          ) : (
                            detail.history.map((h) => (
                              <TableRow key={h.id}>
                                <TableCell className="font-mono">{h.partitionKey}</TableCell>
                                <TableCell className="font-mono text-[11px]">{h.cursor}</TableCell>
                                <TableCell className="text-right font-mono tabular-nums">
                                  {formatNumber(h.itemsCount)}
                                </TableCell>
                                <TableCell
                                  className="font-mono text-[11px] text-muted-foreground"
                                  title={formatTimestamp(h.recordedAt)}
                                >
                                  {formatRelativeTime(h.recordedAt)}
                                </TableCell>
                              </TableRow>
                            ))
                          )}
                        </TableBody>
                      </Table>
                    </CardContent>
                  </Card>
                </TabsContent>
              </Tabs>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
