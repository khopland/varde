import * as React from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  CheckCircle2,
  Compass,
  Eraser,
  Eye,
  FastForward,
  History,
  Pause,
  Play,
  Radio,
  RefreshCw,
  RotateCcw,
  XCircle,
} from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useCapabilities } from '@/lib/use-capabilities';
import { useAppContext } from '@/lib/app-context';
import { formatNumber, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { StatusBadge } from '@/components/varde/StatusBadge';
import {
  ConfirmFeedActionDialog,
  type FeedConfirmAction,
  PeekPartitionDialog,
  SeekPartitionDialog,
  StartReplayDialog,
} from './feeds/FeedDialogs';

export function FeedsPage() {
  const { refreshMs } = useAppContext();
  const queryClient = useQueryClient();
  const [selectedFeed, setSelectedFeed] = React.useState<string | null>(null);
  const [confirmAction, setConfirmAction] = React.useState<FeedConfirmAction | null>(null);


  const [replayOpen, setReplayOpen] = React.useState(false);

  const [seekTarget, setSeekTarget] = React.useState<{ partition: string; cursor: string } | null>(null);
  const [peekPartition, setPeekPartition] = React.useState<string | null>(null);

  const { data: capabilities } = useCapabilities();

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

  const invalidateFeed = (name: string) => {
    void queryClient.invalidateQueries({ queryKey: ['feeds'] });
    void queryClient.invalidateQueries({ queryKey: ['feed-detail', name] });
  };

  const togglePause = useMutation({
    mutationFn: ({ name, paused }: { name: string; paused: boolean }) =>
      paused ? api.resumeFeed(name) : api.pauseFeed(name),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed feed ${vars.name}` : `Paused feed ${vars.name}`);
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const togglePartitionPause = useMutation({
    mutationFn: ({ name, partition, paused }: { name: string; partition: string; paused: boolean }) =>
      paused ? api.resumeFeedPartition(name, partition) : api.pauseFeedPartition(name, partition),
    onSuccess: (_res, vars) => {
      toast.success(
        vars.paused
          ? `Resumed partition ${vars.partition}`
          : `Paused partition ${vars.partition}`,
      );
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const pollNow = useMutation({
    mutationFn: ({ name, partition }: { name: string; partition?: string }) =>
      api.pollFeedNow(name, partition),
    onSuccess: (_res, vars) => {
      toast.success(
        vars.partition
          ? `Triggered poll for ${vars.name}/${vars.partition}`
          : `Triggered poll for ${vars.name}`,
      );
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const cancelReplay = useMutation({
    mutationFn: ({ name, replayId }: { name: string; replayId: string }) =>
      api.cancelFeedReplay(name, replayId),
    onSuccess: (res, vars) => {
      toast.success(res.cancelled ? `Cancelled replay ${vars.replayId}` : 'Replay already finished');
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;
  const canRunFeedActions = Boolean(capabilities?.canMutate && capabilities?.feedAdmin);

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
                <CardHeader className="flex-col gap-3 space-y-0 sm:flex-row sm:items-center sm:justify-between">
                  <div>
                    <CardTitle className="flex items-center gap-2 font-mono">
                      {detail.name}
                      <StatusBadge state={detail.paused ? 'PAUSED' : 'ACTIVE'} />
                    </CardTitle>
                    <CardDescription>
                      {detail.partitions.length} partition(s) · {detail.replays.length} replay(s)
                    </CardDescription>
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!canMutate || togglePause.isPending}
                      onClick={() => togglePause.mutate({ name: detail.name, paused: detail.paused })}
                    >
                      {detail.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                      {detail.paused ? 'Resume' : 'Pause'}
                    </Button>
                    {canRunFeedActions && (
                      <>
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={pollNow.isPending}
                          onClick={() => pollNow.mutate({ name: detail.name })}
                        >
                          <RefreshCw className="h-3.5 w-3.5" />
                          Poll now
                        </Button>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={() => setConfirmAction({ kind: 'skip-failing' })}
                        >
                          <FastForward className="h-3.5 w-3.5" />
                          Skip failing
                        </Button>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={() => setConfirmAction({ kind: 'clear-dedup' })}
                        >
                          <Eraser className="h-3.5 w-3.5" />
                          Clear dedup
                        </Button>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={() => setConfirmAction({ kind: 'reset' })}
                        >
                          <RotateCcw className="h-3.5 w-3.5" />
                          Reset
                        </Button>
                        <Button
                          size="sm"
                          variant="outline"
                          onClick={() => setConfirmAction({ kind: 'complete' })}
                        >
                          <CheckCircle2 className="h-3.5 w-3.5" />
                          Complete
                        </Button>
                      </>
                    )}
                  </div>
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
                            <TableHead>State</TableHead>
                            <TableHead className="text-right">Processed</TableHead>
                            <TableHead>Errors</TableHead>
                            <TableHead>Last poll</TableHead>
                            <TableHead className="text-right">Actions</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.partitions.map((p) => (
                            <TableRow key={p.partitionKey}>
                              <TableCell className="font-mono font-medium">{p.partitionKey}</TableCell>
                              <TableCell className="max-w-[160px] truncate font-mono text-[11px]" title={p.cursor}>
                                {p.cursor || '—'}
                              </TableCell>
                              <TableCell>
                                <StatusBadge state={p.paused ? 'PAUSED' : 'LIVE'} showDot={false} />
                              </TableCell>
                              <TableCell className="text-right font-mono tabular-nums">
                                {formatNumber(p.itemsProcessed)}
                              </TableCell>
                              <TableCell className="max-w-[180px]">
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
                              <TableCell className="text-right">
                                <div className="flex justify-end gap-1">
                                  <Button
                                    size="sm"
                                    variant="ghost"
                                    title={p.paused ? 'Resume partition' : 'Pause partition'}
                                    disabled={!canMutate || togglePartitionPause.isPending}
                                    onClick={() =>
                                      togglePartitionPause.mutate({
                                        name: detail.name,
                                        partition: p.partitionKey,
                                        paused: p.paused,
                                      })
                                    }
                                  >
                                    {p.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                                  </Button>
                                  {canRunFeedActions && (
                                    <>
                                      <Button
                                        size="sm"
                                        variant="ghost"
                                        title="Poll partition now"
                                        disabled={pollNow.isPending}
                                        onClick={() =>
                                          pollNow.mutate({ name: detail.name, partition: p.partitionKey })
                                        }
                                      >
                                        <RefreshCw className="h-3.5 w-3.5" />
                                      </Button>
                                      <Button
                                        size="sm"
                                        variant="ghost"
                                        title="Peek entries"
                                        disabled={!capabilities?.seesPayloads}
                                        onClick={() => {
                                          setPeekPartition(p.partitionKey);
                                        }}
                                      >
                                        <Eye className="h-3.5 w-3.5" />
                                      </Button>
                                      <Button
                                        size="sm"
                                        variant="ghost"
                                        title="Seek cursor or time"
                                        onClick={() => {
                                          setSeekTarget({ partition: p.partitionKey, cursor: p.cursor });
                                        }}
                                      >
                                        <Compass className="h-3.5 w-3.5" />
                                      </Button>
                                      <Button
                                        size="sm"
                                        variant="ghost"
                                        title="Reset partition"
                                        onClick={() =>
                                          setConfirmAction({ kind: 'reset', partition: p.partitionKey })
                                        }
                                      >
                                        <RotateCcw className="h-3.5 w-3.5" />
                                      </Button>
                                    </>
                                  )}
                                </div>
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
                    {canRunFeedActions && (
                      <CardHeader className="flex-row items-center justify-between space-y-0 pb-3">
                        <CardDescription>Trigger a bounded replay without advancing live cursors.</CardDescription>
                        <Button size="sm" variant="outline" onClick={() => setReplayOpen(true)}>
                          <History className="h-3.5 w-3.5" />
                          Start replay
                        </Button>
                      </CardHeader>
                    )}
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
                            {canRunFeedActions && <TableHead className="text-right">Actions</TableHead>}
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.replays.length === 0 ? (
                            <TableRow>
                              <TableCell
                                colSpan={canRunFeedActions ? 7 : 6}
                                className="py-8 text-center text-muted-foreground"
                              >
                                No replays recorded for this feed.
                              </TableCell>
                            </TableRow>
                          ) : (
                            detail.replays.map((r) => {
                              const cancellable = r.state === 'PENDING' || r.state === 'RUNNING';
                              return (
                                <TableRow key={r.id}>
                                  <TableCell className="max-w-[120px] truncate font-mono text-[11px]" title={r.id}>
                                    {r.id}
                                  </TableCell>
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
                                  {canRunFeedActions && (
                                    <TableCell className="text-right">
                                      {cancellable && (
                                        <Button
                                          size="sm"
                                          variant="ghost"
                                          disabled={cancelReplay.isPending}
                                          onClick={() =>
                                            cancelReplay.mutate({ name: detail.name, replayId: r.id })
                                          }
                                        >
                                          <XCircle className="h-3.5 w-3.5" />
                                          Cancel
                                        </Button>
                                      )}
                                    </TableCell>
                                  )}
                                </TableRow>
                              );
                            })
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
                            <TableHead>Event</TableHead>
                            <TableHead>Recorded</TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {detail.history.length === 0 ? (
                            <TableRow>
                              <TableCell colSpan={3} className="py-8 text-center text-muted-foreground">
                                No cursor history entries yet.
                              </TableCell>
                            </TableRow>
                          ) : (
                            detail.history.map((h) => (
                              <TableRow key={h.id}>
                                <TableCell className="font-mono">{h.partitionKey}</TableCell>
                                <TableCell className="font-mono text-[11px]">{h.cursor}</TableCell>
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

      {confirmAction && detail && (
        <ConfirmFeedActionDialog
          feed={detail.name}
          action={confirmAction}
          onClose={() => setConfirmAction(null)}
          onDone={() => invalidateFeed(detail.name)}
        />
      )}
      {seekTarget && detail && (
        <SeekPartitionDialog
          feed={detail.name}
          partition={seekTarget.partition}
          cursor={seekTarget.cursor}
          onClose={() => setSeekTarget(null)}
          onDone={() => invalidateFeed(detail.name)}
        />
      )}
      {replayOpen && detail && (
        <StartReplayDialog
          feed={detail.name}
          defaultPartition={detail.partitions[0]?.partitionKey ?? 'default'}
          onClose={() => setReplayOpen(false)}
          onDone={() => invalidateFeed(detail.name)}
        />
      )}
      {peekPartition && detail && (
        <PeekPartitionDialog feed={detail.name} partition={peekPartition} onClose={() => setPeekPartition(null)} />
      )}
    </div>
  );
}
