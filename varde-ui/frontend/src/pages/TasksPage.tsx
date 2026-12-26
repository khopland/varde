import * as React from 'react';
import { useNavigate, useSearch } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { FastForward, GitBranch, Layers, PauseCircle, PlayCircle, RotateCcw, Search, Trash2, Wrench, X, XCircle } from 'lucide-react';
import { toast } from 'sonner';
import { api, QUEUE_STATES, resolveBulkTarget } from '@/api/client';
import type { BulkAction, TaskState } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { useCapabilities } from '@/lib/use-capabilities';
import { progressLabel, taskActions } from '@/lib/task-actions';
import { cn, formatNumber, formatRelativeTime } from '@/lib/utils';
import { Card, CardContent } from '@/components/ui/card';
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
import { DecodeCheckPanel } from '@/components/varde/DecodeCheckPanel';
import { BulkPatchDialog } from '@/components/varde/BulkPatchDialog';

const STATES: Array<{ value: '' | TaskState; label: string }> = [
  { value: '', label: 'All' },
  { value: 'READY', label: 'Ready' },
  { value: 'RUNNING', label: 'Running' },
  { value: 'RETRY', label: 'Retry' },
  { value: 'SUSPENDED', label: 'Suspended' },
  { value: 'FAILED', label: 'Failed' },
  { value: 'DONE', label: 'Done' },
  { value: 'CANCELED', label: 'Canceled' },
];

export function TasksPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const search = useSearch({ strict: false }) as { topic?: string; state?: string; identifier?: string };

  const [topic, setTopic] = React.useState(search.topic ?? '');
  const [state, setState] = React.useState(search.state ?? '');
  const [identifier, setIdentifier] = React.useState(search.identifier ?? '');
  const [errorSignature, setErrorSignature] = React.useState('');
  const [reviveRate, setReviveRate] = React.useState('');
  const [patchDialogOpen, setPatchDialogOpen] = React.useState(false);
  const [cursorStack, setCursorStack] = React.useState<number[]>([]);
  const limit = 50;
  const after = cursorStack.length > 0 ? cursorStack[cursorStack.length - 1] : undefined;

  const [bulkAction, setBulkAction] = React.useState<BulkAction | null>(null);

  React.useEffect(() => {
    setTopic(search.topic ?? '');
    setState(search.state ?? '');
    setIdentifier(search.identifier ?? '');
    setErrorSignature('');
    setCursorStack([]);
  }, [search.topic, search.state, search.identifier]);

  const { data: capabilities } = useCapabilities();

  const { data: overview } = useQuery({
    queryKey: ['overview'],
    queryFn: api.overview,
  });

  const { data: deadLetterGroups = [] } = useQuery({
    queryKey: ['dead-letter-groups', topic],
    queryFn: () => api.deadLetterGroups(topic, 50),
    enabled: Boolean(topic) && state === 'FAILED',
  });

  const { data: tasks = [], isLoading } = useQuery({
    queryKey: ['tasks', topic, state, identifier, errorSignature, after],
    queryFn: () =>
      api.tasks({
        topic: topic || undefined,
        state: state || undefined,
        identifier: identifier.trim() || undefined,
        errorSignature: state === 'FAILED' && errorSignature ? errorSignature : undefined,
        limit,
        after,
      }),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: preview, isFetching: previewLoading } = useQuery({
    queryKey: ['bulk-preview', bulkAction, topic, state, errorSignature],
    queryFn: () =>
      api.bulkPreview(bulkAction!, {
        topic: topic || undefined,
        state: state || undefined,
        errorSignature: state === 'FAILED' && errorSignature ? errorSignature : undefined,
        limit: 500,
      }),
    enabled: bulkAction != null,
  });

  const runBulk = useMutation({
    mutationFn: (action: BulkAction) =>
      api.bulkAction(action, {
        topic: topic || undefined,
        state: state || undefined,
        errorSignature: state === 'FAILED' && errorSignature ? errorSignature : undefined,
        ratePerSecond: action === 'retry' && reviveRate ? Number(reviveRate) : undefined,
        limit: 500,
      }),
    onSuccess: (res, action) => {
      if (res.affected > 0) {
        toast.success(`Bulk ${action} affected ${formatNumber(res.affected)} task(s)`);
      } else {
        toast.warning(`Bulk ${action} affected 0 tasks`);
      }
      setBulkAction(null);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
      void queryClient.invalidateQueries({ queryKey: ['dead-letter-groups'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const quickRetry = useMutation({
    mutationFn: (id: number) => api.retryTask(id),
    onSuccess: (res, id) => {
      if (res.affected > 0) toast.success(`Task #${id} revived for retry`);
      else toast.warning(`Task #${id} was not in dead-letter queue`);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const quickRunNow = useMutation({
    mutationFn: (id: number) => api.runNowTask(id),
    onSuccess: (res, id) => {
      if (res.affected > 0) toast.success(`Task #${id} scheduled now`);
      else toast.warning(`Task #${id} was not eligible for run-now`);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const quickSuspend = useMutation({
    mutationFn: (id: number) => api.suspendTask(id),
    onSuccess: (res, id) => {
      if (res.affected > 0) toast.success(`Task #${id} suspended`);
      else toast.warning(`Task #${id} was not ready or scheduled`);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const quickResume = useMutation({
    mutationFn: (id: number) => api.resumeTask(id),
    onSuccess: (res, id) => {
      if (res.affected > 0) toast.success(`Task #${id} resumed`);
      else toast.warning(`Task #${id} was not suspended`);
      void queryClient.invalidateQueries({ queryKey: ['tasks'] });
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;
  const seesPayloads = capabilities?.seesPayloads ?? false;
  const canBulkRetry = canMutate && Boolean(topic) && resolveBulkTarget('retry', state || undefined) != null;
  const canBulkPatch = canBulkRetry && seesPayloads;
  const canBulkCancel = canMutate && Boolean(topic) && resolveBulkTarget('cancel', state || undefined) != null;
  const canBulkDelete = canMutate && Boolean(topic) && resolveBulkTarget('delete', state || undefined) != null;
  const canBulkSuspend = canMutate && Boolean(topic) && resolveBulkTarget('suspend', state || undefined) != null;
  const canBulkResume = canMutate && Boolean(topic) && resolveBulkTarget('resume', state || undefined) != null;
  const canPage = Boolean(topic) && !identifier.trim() && (state === '' || QUEUE_STATES.includes(state));

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Tasks</h1>
          <p className="text-xs text-muted-foreground">
            Filter by topic, state, or identifier. Click any row to inspect payload, attempts, and checkpoints.
          </p>
        </div>
        <div className="flex items-center gap-1.5">
          <Button
            variant="outline"
            size="sm"
            disabled={!canBulkRetry}
            title={!topic ? 'Select a topic first' : !canBulkRetry ? 'Bulk retry applies to dead-letter (Failed) tasks' : undefined}
            onClick={() => setBulkAction('retry')}
          >
            <RotateCcw className="h-3.5 w-3.5" />
            Bulk retry
          </Button>
          {seesPayloads && (
            <Button
              variant="outline"
              size="sm"
              disabled={!canBulkPatch}
              title={!topic ? 'Select a topic first' : !canBulkPatch ? 'Bulk patch applies to dead-letter (Failed) tasks' : undefined}
              onClick={() => setPatchDialogOpen(true)}
            >
              <Wrench className="h-3.5 w-3.5" />
              Bulk patch
            </Button>
          )}
          <Button
            variant="outline"
            size="sm"
            disabled={!canBulkCancel}
            title={!topic ? 'Select a topic first' : !canBulkCancel ? 'Bulk cancel applies to queued (Ready/Running/Retry/Suspended) tasks' : undefined}
            onClick={() => setBulkAction('cancel')}
          >
            <XCircle className="h-3.5 w-3.5" />
            Bulk cancel
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={!canBulkSuspend}
            title={!topic ? 'Select a topic first' : !canBulkSuspend ? 'Bulk suspend applies to waiting (Ready/Retry) tasks' : undefined}
            onClick={() => setBulkAction('suspend')}
          >
            <PauseCircle className="h-3.5 w-3.5" />
            Bulk suspend
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={!canBulkResume}
            title={!topic ? 'Select a topic first' : !canBulkResume ? 'Bulk resume applies to Suspended tasks' : undefined}
            onClick={() => setBulkAction('resume')}
          >
            <PlayCircle className="h-3.5 w-3.5" />
            Bulk resume
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={!canBulkDelete}
            title={!topic ? 'Select a topic first' : !canBulkDelete ? 'Bulk delete applies to dead-letter (Failed) tasks' : undefined}
            onClick={() => setBulkAction('delete')}
          >
            <Trash2 className="h-3.5 w-3.5 text-red-500" />
            Bulk delete
          </Button>
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <div className="flex flex-wrap items-center gap-1 rounded-md border border-border bg-card p-1">
          {STATES.map((s) => (
            <button
              key={s.value || 'ALL'}
              type="button"
              onClick={() => {
                setState(s.value);
                setCursorStack([]);
              }}
              className={cn(
                'rounded px-2.5 py-1 text-xs font-medium transition-colors cursor-pointer',
                state === s.value
                  ? 'bg-primary text-primary-foreground'
                  : 'text-muted-foreground hover:bg-muted hover:text-foreground',
              )}
            >
              {s.label}
            </button>
          ))}
        </div>

        <select
          aria-label="Filter by topic"
          value={topic}
          onChange={(e) => {
            setTopic(e.target.value);
            setCursorStack([]);
          }}
          className="h-8 rounded-md border border-border bg-card px-2.5 text-xs font-mono outline-none focus:ring-2 focus:ring-ring"
        >
          <option value="">All topics</option>
          {(overview?.topics ?? []).map((t) => (
            <option key={t.topic} value={t.topic}>
              {t.topic}
            </option>
          ))}
        </select>

        <div className="relative w-56">
          <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
          <Input
            value={identifier}
            onChange={(e) => {
              setIdentifier(e.target.value);
              setCursorStack([]);
            }}
            placeholder="Exact identifier..."
            className="pl-8 font-mono text-xs"
          />
        </div>

        {errorSignature && (
          <div className="inline-flex items-center gap-1.5 rounded-md border border-primary/40 bg-primary/10 px-2 py-1 text-xs font-mono">
            <span className="max-w-xs truncate" title={errorSignature}>
              sig: {errorSignature}
            </span>
            <button
              type="button"
              aria-label="Clear error signature filter"
              onClick={() => setErrorSignature('')}
              className="text-muted-foreground hover:text-foreground cursor-pointer"
            >
              <X className="h-3 w-3" />
            </button>
          </div>
        )}
      </div>

      {topic && state === 'FAILED' && deadLetterGroups.length > 0 && (
        <Card>
          <CardContent className="p-3">
            <div className="mb-2 flex items-center justify-between text-xs">
              <span className="font-medium">
                Failure Groups ({deadLetterGroups.length}) — click a signature to filter
              </span>
              {errorSignature && (
                <Button variant="ghost" size="sm" className="h-6 text-xs" onClick={() => setErrorSignature('')}>
                  Show all
                </Button>
              )}
            </div>
            <div className="max-h-48 overflow-y-auto rounded border border-border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Error signature</TableHead>
                    <TableHead className="w-24 text-right">Count</TableHead>
                    <TableHead className="w-32 text-right">Newest</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {deadLetterGroups.map((g) => (
                    <TableRow
                      key={g.signature}
                      onClick={() => setErrorSignature(errorSignature === g.signature ? '' : g.signature)}
                      className={cn(
                        'cursor-pointer text-xs',
                        errorSignature === g.signature && 'bg-primary/10',
                      )}
                    >
                      <TableCell className="font-mono">
                        <div className="truncate max-w-xl" title={g.signature}>{g.signature}</div>
                        {g.sampleError && (
                          <div className="truncate max-w-xl text-[10px] text-muted-foreground">{g.sampleError}</div>
                        )}
                      </TableCell>
                      <TableCell className="text-right font-mono font-medium tabular-nums">
                        {formatNumber(g.count)}
                      </TableCell>
                      <TableCell className="text-right font-mono text-[11px] text-muted-foreground">
                        {formatRelativeTime(g.newestDeadAt)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          </CardContent>
        </Card>
      )}

      <Card>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>ID</TableHead>
                <TableHead>Topic</TableHead>
                <TableHead>State</TableHead>
                <TableHead>Attempt</TableHead>
                <TableHead>Progress / Error</TableHead>
                <TableHead>Run at</TableHead>
                <TableHead>Worker</TableHead>
                <TableHead className="text-right">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading ? (
                <TableRow>
                  <TableCell colSpan={8} className="py-10 text-center text-muted-foreground">
                    Loading tasks...
                  </TableCell>
                </TableRow>
              ) : tasks.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={8} className="py-10 text-center text-muted-foreground">
                    No tasks match the current filters.
                  </TableCell>
                </TableRow>
              ) : (
                tasks.map((t) => (
                  <TableRow
                    key={t.id}
                    onClick={() => setSelectedTaskId(t.id)}
                    className="cursor-pointer"
                  >
                    <TableCell className="font-mono font-medium">#{t.id}</TableCell>
                    <TableCell>
                      <div className="font-mono font-medium">{t.topic}</div>
                      {t.identifier && (
                        <div className="font-mono text-[10px] text-muted-foreground">{t.identifier}</div>
                      )}
                    </TableCell>
                    <TableCell>
                      <StatusBadge state={t.state} />
                    </TableCell>
                    <TableCell className="font-mono tabular-nums text-muted-foreground">
                      {t.attempt}
                    </TableCell>
                    <TableCell className="max-w-xs">
                      {t.progress ? (
                        <div className="space-y-1" title={progressLabel(t.progress) ?? undefined}>
                          <div
                            className="h-1.5 w-full overflow-hidden rounded-full bg-muted"
                            role="progressbar"
                            aria-valuenow={t.progress.percent}
                            aria-valuemin={0}
                            aria-valuemax={100}
                          >
                            <div className="h-full bg-primary" style={{ width: `${t.progress.percent}%` }} />
                          </div>
                          <p className="truncate font-mono text-[11px] text-muted-foreground">{progressLabel(t.progress)}</p>
                        </div>
                      ) : t.lastError ? (
                        <p
                          className={cn(
                            'truncate font-mono text-[11px]',
                            t.state === 'SUSPENDED'
                              ? 'text-violet-600 dark:text-violet-400'
                              : 'text-red-600 dark:text-red-400',
                          )}
                        >
                          {t.lastError}
                        </p>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </TableCell>
                    <TableCell className="font-mono text-[11px] text-muted-foreground">
                      {formatRelativeTime(t.runAt)}
                    </TableCell>
                    <TableCell className="font-mono text-[11px] text-muted-foreground">
                      {t.lockedBy ?? '—'}
                    </TableCell>
                    <TableCell className="text-right" onClick={(e) => e.stopPropagation()}>
                      <div className="inline-flex items-center gap-1">
                        <Button
                          variant="ghost"
                          size="icon"
                          className="h-7 w-7"
                          title="Open lineage DAG"
                          onClick={() => void navigate({ to: '/dags', search: { taskId: String(t.id) } as never })}
                        >
                          <GitBranch className="h-3.5 w-3.5" />
                        </Button>
                        {t.state === 'FAILED' && (
                          <Button
                            variant="ghost"
                            size="icon"
                            className="h-7 w-7"
                            title="Revive dead-letter task"
                            disabled={!canMutate}
                            onClick={() => quickRetry.mutate(t.id)}
                          >
                            <RotateCcw className="h-3.5 w-3.5" />
                          </Button>
                        )}
                        {taskActions(t.state).runNow && (
                          <Button
                            variant="ghost"
                            size="icon"
                            className="h-7 w-7"
                            title="Run now"
                            disabled={!canMutate}
                            onClick={() => quickRunNow.mutate(t.id)}
                          >
                            <FastForward className="h-3.5 w-3.5" />
                          </Button>
                        )}
                        {taskActions(t.state).suspend && (
                          <Button
                            variant="ghost"
                            size="icon"
                            className="h-7 w-7"
                            title="Suspend: workers skip it until resumed"
                            aria-label={`Suspend task ${t.id}`}
                            disabled={!canMutate}
                            onClick={() => quickSuspend.mutate(t.id)}
                          >
                            <PauseCircle className="h-3.5 w-3.5" />
                          </Button>
                        )}
                        {taskActions(t.state).resume && (
                          <Button
                            variant="ghost"
                            size="icon"
                            className="h-7 w-7"
                            title="Resume suspended task"
                            aria-label={`Resume task ${t.id}`}
                            disabled={!canMutate}
                            onClick={() => quickResume.mutate(t.id)}
                          >
                            <PlayCircle className="h-3.5 w-3.5" />
                          </Button>
                        )}
                      </div>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      <div className="flex items-center justify-between text-xs text-muted-foreground">
        <span>
          Showing {tasks.length} task(s)
          {canPage ? ` · page ${cursorStack.length + 1}` : ''}
        </span>
        <div className="flex items-center gap-2">
          <Button
            variant="outline"
            size="sm"
            disabled={!canPage || cursorStack.length === 0}
            onClick={() => setCursorStack((prev) => prev.slice(0, -1))}
          >
            Previous
          </Button>
          <Button
            variant="outline"
            size="sm"
            disabled={!canPage || tasks.length < limit}
            onClick={() => {
              const lastId = tasks[tasks.length - 1]?.id;
              if (lastId != null) setCursorStack((prev) => [...prev, lastId]);
            }}
          >
            Next
          </Button>
        </div>
      </div>

      <Dialog open={bulkAction != null} onOpenChange={(open) => !open && setBulkAction(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 capitalize">
              <Layers className="h-4 w-4 text-primary" />
              Dry-run bulk {bulkAction}
            </DialogTitle>
            <DialogDescription>
              Scope: topic <span className="font-mono">{topic || 'ALL'}</span> · state{' '}
              <span className="font-mono">{state || 'ALL'}</span> (capped at 500 tasks per batch).
            </DialogDescription>
          </DialogHeader>

          {bulkAction === 'retry' && topic && (
            <>
              <DecodeCheckPanel
                topic={topic}
                errorSignature={errorSignature || undefined}
                onSelectTask={(id) => {
                  setBulkAction(null);
                  setSelectedTaskId(id);
                }}
              />
              <div className="flex items-center justify-between rounded-md border border-border bg-muted/20 px-3 py-2 text-xs">
                <span className="text-muted-foreground">Revive pacing (avoid flooding downstream)</span>
                <select
                  aria-label="Revive rate"
                  value={reviveRate}
                  onChange={(e) => setReviveRate(e.target.value)}
                  className="h-7 rounded border border-border bg-card px-2 text-xs"
                >
                  <option value="">Immediate</option>
                  <option value="10">10 / sec</option>
                  <option value="50">50 / sec</option>
                  <option value="100">100 / sec</option>
                </select>
              </div>
            </>
          )}

          <div className="rounded-md border border-border bg-muted/30 p-3 text-xs">
            {previewLoading ? (
              <span className="text-muted-foreground">Calculating affected tasks...</span>
            ) : preview ? (
              <div className="space-y-2">
                <div className="font-medium">
                  Matched <span className="font-mono text-primary">{formatNumber(preview.count)}</span> task(s)
                </div>
                {preview.ids.length > 0 && (
                  <div className="font-mono text-[11px] text-muted-foreground">
                    Sample IDs: {preview.ids.slice(0, 12).map((id) => `#${id}`).join(', ')}
                    {preview.ids.length > 12 ? ` (+${preview.ids.length - 12} more)` : ''}
                  </div>
                )}
              </div>
            ) : null}
          </div>

          <DialogFooter>
            <Button variant="outline" onClick={() => setBulkAction(null)}>
              Cancel
            </Button>
            <Button
              variant={bulkAction === 'delete' ? 'destructive' : 'default'}
              disabled={!bulkAction || !preview || preview.count === 0 || runBulk.isPending}
              onClick={() => bulkAction && runBulk.mutate(bulkAction)}
            >
              Confirm {bulkAction} ({preview?.count ?? 0})
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
      {topic && (
        <BulkPatchDialog
          open={patchDialogOpen}
          onOpenChange={setPatchDialogOpen}
          topic={topic}
          errorSignature={errorSignature || undefined}
        />
      )}
    </div>
  );
}
