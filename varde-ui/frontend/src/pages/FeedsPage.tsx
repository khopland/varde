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
import type { FeedPeekPage } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { formatNumber, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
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

type FeedConfirmAction =
  | { kind: 'reset'; partition?: string }
  | { kind: 'complete'; partition?: string }
  | { kind: 'clear-dedup'; partition?: string }
  | { kind: 'skip-failing' };

export function FeedsPage() {
  const { refreshMs } = useAppContext();
  const queryClient = useQueryClient();
  const [selectedFeed, setSelectedFeed] = React.useState<string | null>(null);
  const [confirmAction, setConfirmAction] = React.useState<FeedConfirmAction | null>(null);
  const [skipCount, setSkipCount] = React.useState('1');

  const [seekPartition, setSeekPartition] = React.useState<string | null>(null);
  const [seekMode, setSeekMode] = React.useState<'cursor' | 'time' | 'beginning' | 'latest'>('cursor');
  const [seekValue, setSeekValue] = React.useState('');

  const [replayOpen, setReplayOpen] = React.useState(false);
  const [replayPartition, setReplayPartition] = React.useState('');
  const [replayMode, setReplayMode] = React.useState<'cursor' | 'time'>('cursor');
  const [replayFrom, setReplayFrom] = React.useState('');
  const [replayTo, setReplayTo] = React.useState('');

  const [peekPartition, setPeekPartition] = React.useState<string | null>(null);
  const [peekParams, setPeekParams] = React.useState<{
    from?: 'current' | 'beginning' | 'latest';
    cursor?: string;
    backward?: boolean;
    limit?: number;
  }>({ from: 'current', limit: 20 });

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

  const {
    data: peekPage,
    isFetching: peekLoading,
    error: peekError,
    refetch: refetchPeek,
  } = useQuery<FeedPeekPage>({
    queryKey: ['feed-peek', selectedFeed, peekPartition, peekParams],
    queryFn: () => api.peekFeedPartition(selectedFeed!, peekPartition!, peekParams),
    enabled: Boolean(selectedFeed && peekPartition),
    retry: false,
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

  const runConfirmedAction = useMutation({
    mutationFn: async ({ name, action }: { name: string; action: FeedConfirmAction }) => {
      switch (action.kind) {
        case 'reset':
          await api.resetFeed(name, action.partition);
          return action.partition
            ? `Reset partition ${action.partition}`
            : `Reset feed ${name}`;
        case 'complete':
          await api.completeFeed(name, action.partition);
          return action.partition
            ? `Completed partition ${action.partition}`
            : `Completed feed ${name}`;
        case 'clear-dedup': {
          const res = await api.clearFeedDedup(name, action.partition);
          return `Cleared ${res.cleared} deduplication key(s)`;
        }
        case 'skip-failing': {
          const count = Math.max(1, Number.parseInt(skipCount, 10) || 1);
          const res = await api.skipFailingFeed(name, count);
          return `Skipped ${res.skipped} failing entry/entries`;
        }
      }
    },
    onSuccess: (message, vars) => {
      toast.success(message);
      setConfirmAction(null);
      setSkipCount('1');
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const seekMutation = useMutation({
    mutationFn: ({ name, partition }: { name: string; partition: string }) => {
      if (seekMode === 'beginning' || seekMode === 'latest') {
        return api.seekFeedPartition(name, partition, { position: seekMode });
      }
      if (seekMode === 'time') {
        return api.seekFeedPartition(name, partition, { time: seekValue });
      }
      return api.seekFeedPartition(name, partition, { cursor: seekValue });
    },
    onSuccess: (_res, vars) => {
      toast.success(`Sought ${vars.partition}`);
      setSeekPartition(null);
      setSeekValue('');
      invalidateFeed(vars.name);
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const startReplay = useMutation({
    mutationFn: (name: string) =>
      api.startFeedReplay(
        name,
        replayMode === 'cursor'
          ? { partition: replayPartition, fromCursor: replayFrom, toCursor: replayTo }
          : { partition: replayPartition, fromTime: replayFrom, toTime: replayTo },
      ),
    onSuccess: (res, name) => {
      toast.success(`Started replay ${res.replayId}`);
      setReplayOpen(false);
      setReplayFrom('');
      setReplayTo('');
      invalidateFeed(name);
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

  const openReplayDialog = () => {
    if (!detail) return;
    setReplayPartition(detail.partitions[0]?.partitionKey ?? 'default');
    setReplayMode('cursor');
    setReplayFrom('');
    setReplayTo('');
    setReplayOpen(true);
  };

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
                                        onClick={() => {
                                          setPeekPartition(p.partitionKey);
                                          setPeekParams({ from: 'current', limit: 20 });
                                        }}
                                      >
                                        <Eye className="h-3.5 w-3.5" />
                                      </Button>
                                      <Button
                                        size="sm"
                                        variant="ghost"
                                        title="Seek cursor or time"
                                        onClick={() => {
                                          setSeekPartition(p.partitionKey);
                                          setSeekMode('cursor');
                                          setSeekValue(p.cursor);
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
                        <Button size="sm" variant="outline" onClick={openReplayDialog}>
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

      {/* Confirm destructive feed/partition action */}
      <Dialog open={confirmAction !== null} onOpenChange={(open) => !open && setConfirmAction(null)}>
        <DialogContent>
          {confirmAction && detail && (
            <>
              <DialogHeader>
                <DialogTitle>
                  {confirmAction.kind === 'reset' && 'Reset feed cursor'}
                  {confirmAction.kind === 'complete' && 'Complete feed'}
                  {confirmAction.kind === 'clear-dedup' && 'Clear deduplication keys'}
                  {confirmAction.kind === 'skip-failing' && 'Skip failing entries'}
                </DialogTitle>
                <DialogDescription>
                  {confirmAction.kind === 'reset' &&
                    `Resets ${confirmAction.partition ? `partition ${confirmAction.partition}` : `all partitions of ${detail.name}`} to the initial cursor, clears deduplication state, and resumes polling.`}
                  {confirmAction.kind === 'complete' &&
                    `Permanently marks ${confirmAction.partition ? `partition ${confirmAction.partition}` : detail.name} as completed so it stops polling.`}
                  {confirmAction.kind === 'clear-dedup' &&
                    `Deletes stored deduplication keys for ${confirmAction.partition ? `partition ${confirmAction.partition}` : detail.name}. Subsequent polls may re-ingest previously seen keys.`}
                  {confirmAction.kind === 'skip-failing' &&
                    `Advances past failing entry/entries on ${detail.name} on the next poll without re-running the handler on them.`}
                </DialogDescription>
              </DialogHeader>
              {confirmAction.kind === 'skip-failing' && (
                <div className="space-y-1.5">
                  <label className="text-xs font-medium" htmlFor="skip-count">
                    Entries to skip
                  </label>
                  <Input
                    id="skip-count"
                    type="number"
                    min={1}
                    value={skipCount}
                    onChange={(e) => setSkipCount(e.target.value)}
                  />
                </div>
              )}
              <DialogFooter>
                <Button variant="outline" onClick={() => setConfirmAction(null)}>
                  Cancel
                </Button>
                <Button
                  disabled={runConfirmedAction.isPending}
                  onClick={() => runConfirmedAction.mutate({ name: detail.name, action: confirmAction })}
                >
                  Confirm
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>

      {/* Seek partition dialog */}
      <Dialog open={seekPartition !== null} onOpenChange={(open) => !open && setSeekPartition(null)}>
        <DialogContent>
          {seekPartition && detail && (
            <>
              <DialogHeader>
                <DialogTitle className="font-mono">
                  Seek {detail.name}/{seekPartition}
                </DialogTitle>
                <DialogDescription>
                  Move the partition cursor to an explicit cursor, timestamp, beginning, or latest position.
                </DialogDescription>
              </DialogHeader>
              <div className="space-y-3">
                <div className="flex flex-wrap gap-1.5">
                  {(['cursor', 'time', 'beginning', 'latest'] as const).map((m) => (
                    <Button
                      key={m}
                      size="sm"
                      variant={seekMode === m ? 'default' : 'outline'}
                      onClick={() => setSeekMode(m)}
                    >
                      {m}
                    </Button>
                  ))}
                </div>
                {(seekMode === 'cursor' || seekMode === 'time') && (
                  <Input
                    placeholder={seekMode === 'time' ? '2026-04-20T09:00:00Z' : 'Cursor value'}
                    value={seekValue}
                    onChange={(e) => setSeekValue(e.target.value)}
                  />
                )}
              </div>
              <DialogFooter>
                <Button variant="outline" onClick={() => setSeekPartition(null)}>
                  Cancel
                </Button>
                <Button
                  disabled={
                    seekMutation.isPending ||
                    ((seekMode === 'cursor' || seekMode === 'time') && !seekValue.trim())
                  }
                  onClick={() => seekMutation.mutate({ name: detail.name, partition: seekPartition })}
                >
                  Seek
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>

      {/* Start replay dialog */}
      <Dialog open={replayOpen} onOpenChange={setReplayOpen}>
        <DialogContent>
          {detail && (
            <>
              <DialogHeader>
                <DialogTitle className="font-mono">Start replay on {detail.name}</DialogTitle>
                <DialogDescription>
                  Replays a bounded range without changing the live partition cursor.
                </DialogDescription>
              </DialogHeader>
              <div className="space-y-3">
                <div className="space-y-1">
                  <label className="text-xs font-medium" htmlFor="replay-partition">
                    Partition
                  </label>
                  <Input
                    id="replay-partition"
                    value={replayPartition}
                    onChange={(e) => setReplayPartition(e.target.value)}
                  />
                </div>
                <div className="flex gap-1.5">
                  <Button
                    size="sm"
                    variant={replayMode === 'cursor' ? 'default' : 'outline'}
                    onClick={() => setReplayMode('cursor')}
                  >
                    Cursor range
                  </Button>
                  <Button
                    size="sm"
                    variant={replayMode === 'time' ? 'default' : 'outline'}
                    onClick={() => setReplayMode('time')}
                  >
                    Time range
                  </Button>
                </div>
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    placeholder={replayMode === 'time' ? 'From (ISO-8601)' : 'From cursor'}
                    value={replayFrom}
                    onChange={(e) => setReplayFrom(e.target.value)}
                  />
                  <Input
                    placeholder={replayMode === 'time' ? 'To (ISO-8601)' : 'To cursor'}
                    value={replayTo}
                    onChange={(e) => setReplayTo(e.target.value)}
                  />
                </div>
              </div>
              <DialogFooter>
                <Button variant="outline" onClick={() => setReplayOpen(false)}>
                  Cancel
                </Button>
                <Button
                  disabled={
                    startReplay.isPending ||
                    !replayPartition.trim() ||
                    !replayFrom.trim() ||
                    !replayTo.trim()
                  }
                  onClick={() => startReplay.mutate(detail.name)}
                >
                  Start replay
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>

      {/* Peek entries dialog */}
      <Dialog open={peekPartition !== null} onOpenChange={(open) => !open && setPeekPartition(null)}>
        <DialogContent className="max-w-2xl">
          {peekPartition && detail && (
            <>
              <DialogHeader>
                <DialogTitle className="font-mono">
                  Peek {detail.name}/{peekPartition}
                </DialogTitle>
                <DialogDescription>
                  Read-only inspection of upstream entries. Never mutates cursors or tasks.
                </DialogDescription>
              </DialogHeader>
              <div className="flex flex-wrap items-center gap-1.5">
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => setPeekParams({ from: 'beginning', limit: 20 })}
                >
                  Beginning
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => setPeekParams({ from: 'current', limit: 20 })}
                >
                  Current
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => setPeekParams({ from: 'latest', limit: 20 })}
                >
                  Latest
                </Button>
                {peekPage && (
                  <>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!peekPage.nextCursor}
                      onClick={() =>
                        setPeekParams({ cursor: peekPage.nextCursor, backward: false, limit: 20 })
                      }
                    >
                      Next page
                    </Button>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!peekPage.cursor}
                      onClick={() =>
                        setPeekParams({ cursor: peekPage.cursor, backward: true, limit: 20 })
                      }
                    >
                      Previous page
                    </Button>
                  </>
                )}
                <Button size="sm" variant="ghost" onClick={() => void refetchPeek()}>
                  <RefreshCw className="h-3.5 w-3.5" />
                </Button>
              </div>
              {peekLoading ? (
                <div className="py-8 text-center text-xs text-muted-foreground">Peeking entries...</div>
              ) : peekError ? (
                <div className="rounded-md border border-red-500/40 bg-red-500/10 p-3 font-mono text-xs text-red-500">
                  {peekError instanceof Error ? peekError.message : 'Peek failed'}
                </div>
              ) : peekPage ? (
                <div className="space-y-2">
                  <div className="flex flex-wrap gap-3 font-mono text-[11px] text-muted-foreground">
                    <span>cursor: {peekPage.cursor || '—'}</span>
                    <span>next: {peekPage.nextCursor || '—'}</span>
                    <span>entries: {peekPage.entries.length}</span>
                    <span>more: {String(peekPage.more)}</span>
                  </div>
                  <pre className="max-h-[340px] overflow-auto rounded-md border bg-muted/40 p-3 font-mono text-[11px]">
                    {JSON.stringify(peekPage.entries, null, 2)}
                  </pre>
                </div>
              ) : null}
              <DialogFooter>
                <Button variant="outline" onClick={() => setPeekPartition(null)}>
                  Close
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
}
