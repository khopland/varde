import * as React from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import { RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { FeedPeekPage } from '@/api/types';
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

export type FeedConfirmAction =
  | { kind: 'reset'; partition?: string }
  | { kind: 'complete'; partition?: string }
  | { kind: 'clear-dedup'; partition?: string }
  | { kind: 'skip-failing' };

/** Confirms a destructive action on a feed or one of its partitions, then runs it. */
export function ConfirmFeedActionDialog({
  feed,
  action,
  onClose,
  onDone,
}: {
  feed: string;
  action: FeedConfirmAction;
  onClose: () => void;
  onDone: () => void;
}) {
  const [skipCount, setSkipCount] = React.useState('1');
  const run = useMutation({
    mutationFn: async () => {
      switch (action.kind) {
        case 'reset':
          await api.resetFeed(feed, action.partition);
          return action.partition ? `Reset partition ${action.partition}` : `Reset feed ${feed}`;
        case 'complete':
          await api.completeFeed(feed, action.partition);
          return action.partition ? `Completed partition ${action.partition}` : `Completed feed ${feed}`;
        case 'clear-dedup': {
          const res = await api.clearFeedDedup(feed, action.partition);
          return `Cleared ${res.cleared} deduplication key(s)`;
        }
        case 'skip-failing': {
          const count = Math.max(1, Number.parseInt(skipCount, 10) || 1);
          const res = await api.skipFailingFeed(feed, count);
          return `Skipped ${res.skipped} failing entry/entries`;
        }
      }
    },
    onSuccess: (message) => {
      toast.success(message);
      onDone();
      onClose();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        {(
          <>
            <DialogHeader>
              <DialogTitle>
                {action.kind === 'reset' && 'Reset feed cursor'}
                {action.kind === 'complete' && 'Complete feed'}
                {action.kind === 'clear-dedup' && 'Clear deduplication keys'}
                {action.kind === 'skip-failing' && 'Skip failing entries'}
              </DialogTitle>
              <DialogDescription>
                {action.kind === 'reset' &&
                  `Resets ${action.partition ? `partition ${action.partition}` : `all partitions of ${feed}`} to the initial cursor, clears deduplication state, and resumes polling.`}
                {action.kind === 'complete' &&
                  `Permanently marks ${action.partition ? `partition ${action.partition}` : feed} as completed so it stops polling.`}
                {action.kind === 'clear-dedup' &&
                  `Deletes stored deduplication keys for ${action.partition ? `partition ${action.partition}` : feed}. Subsequent polls may re-ingest previously seen keys.`}
                {action.kind === 'skip-failing' &&
                  `Advances past failing entry/entries on ${feed} on the next poll without re-running the handler on them.`}
              </DialogDescription>
            </DialogHeader>
            {action.kind === 'skip-failing' && (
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
              <Button variant="outline" onClick={onClose}>
                Cancel
              </Button>
              <Button
                disabled={run.isPending}
                onClick={() => run.mutate()}
              >
                Confirm
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

type SeekMode = 'cursor' | 'time' | 'beginning' | 'latest';

/** Moves a partition's cursor to a cursor, a time, its beginning, or the latest entry. */
export function SeekPartitionDialog({
  feed,
  partition,
  cursor,
  onClose,
  onDone,
}: {
  feed: string;
  partition: string;
  cursor: string;
  onClose: () => void;
  onDone: () => void;
}) {
  const [seekMode, setSeekMode] = React.useState<SeekMode>('cursor');
  const [seekValue, setSeekValue] = React.useState(cursor);
  const seek = useMutation({
    mutationFn: () => {
      if (seekMode === 'beginning' || seekMode === 'latest') {
        return api.seekFeedPartition(feed, partition, { position: seekMode });
      }
      if (seekMode === 'time') {
        return api.seekFeedPartition(feed, partition, { time: seekValue });
      }
      return api.seekFeedPartition(feed, partition, { cursor: seekValue });
    },
    onSuccess: () => {
      toast.success(`Sought ${partition}`);
      onDone();
      onClose();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        {(
          <>
            <DialogHeader>
              <DialogTitle className="font-mono">
                Seek {feed}/{partition}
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
              <Button variant="outline" onClick={onClose}>
                Cancel
              </Button>
              <Button
                disabled={
                  seek.isPending ||
                  ((seekMode === 'cursor' || seekMode === 'time') && !seekValue.trim())
                }
                onClick={() => seek.mutate()}
              >
                Seek
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

/** Starts a replay of a bounded cursor or time range of one partition. */
export function StartReplayDialog({
  feed,
  defaultPartition,
  onClose,
  onDone,
}: {
  feed: string;
  defaultPartition: string;
  onClose: () => void;
  onDone: () => void;
}) {
  const [replayPartition, setReplayPartition] = React.useState(defaultPartition);
  const [replayMode, setReplayMode] = React.useState<'cursor' | 'time'>('cursor');
  const [replayFrom, setReplayFrom] = React.useState('');
  const [replayTo, setReplayTo] = React.useState('');
  const startReplay = useMutation({
    mutationFn: () =>
      api.startFeedReplay(
        feed,
        replayMode === 'cursor'
          ? { partition: replayPartition, fromCursor: replayFrom, toCursor: replayTo }
          : { partition: replayPartition, fromTime: replayFrom, toTime: replayTo },
      ),
    onSuccess: (res) => {
      toast.success(`Started replay ${res.replayId}`);
      onDone();
      onClose();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        {(
          <>
            <DialogHeader>
              <DialogTitle className="font-mono">Start replay on {feed}</DialogTitle>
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
              <Button variant="outline" onClick={onClose}>
                Cancel
              </Button>
              <Button
                disabled={
                  startReplay.isPending ||
                  !replayPartition.trim() ||
                  !replayFrom.trim() ||
                  !replayTo.trim()
                }
                onClick={() => startReplay.mutate()}
              >
                Start replay
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

type PeekParams = {
  from?: 'current' | 'beginning' | 'latest';
  cursor?: string;
  backward?: boolean;
  limit?: number;
};

/** Reads a page of a partition's upstream entries without moving its cursor. */
export function PeekPartitionDialog({
  feed,
  partition,
  onClose,
}: {
  feed: string;
  partition: string;
  onClose: () => void;
}) {
  const [peekParams, setPeekParams] = React.useState<PeekParams>({ from: 'current', limit: 20 });
  const {
    data: peekPage,
    isFetching: peekLoading,
    error: peekError,
    refetch: refetchPeek,
  } = useQuery<FeedPeekPage>({
    queryKey: ['feed-peek', feed, partition, peekParams],
    queryFn: () => api.peekFeedPartition(feed, partition, peekParams),
    retry: false,
  });

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="max-w-2xl">
        {(
          <>
            <DialogHeader>
              <DialogTitle className="font-mono">
                Peek {feed}/{partition}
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
              <Button variant="outline" onClick={onClose}>
                Close
              </Button>
            </DialogFooter>
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
