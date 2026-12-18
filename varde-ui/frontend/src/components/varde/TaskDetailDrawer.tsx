import { useNavigate } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { FastForward, GitBranch, PauseCircle, PlayCircle, RotateCcw, Trash2, XCircle } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import { taskActions } from '@/lib/task-actions';
import { formatDurationMs, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from '@/components/ui/sheet';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Button } from '@/components/ui/button';
import { StatusBadge } from './StatusBadge';
import { JsonCodeBlock } from './JsonCodeBlock';

export function TaskDetailDrawer() {
  const { selectedTaskId, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const { data: capabilities } = useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
  });

  const {
    data: task,
    isLoading,
    isError,
    error,
    refetch,
  } = useQuery({
    queryKey: ['task-detail', selectedTaskId],
    queryFn: () => api.taskDetail(selectedTaskId!),
    enabled: selectedTaskId != null,
  });

  const { data: attempts = [] } = useQuery({
    queryKey: ['task-attempts', selectedTaskId],
    queryFn: () => api.taskAttempts(selectedTaskId!),
    enabled: selectedTaskId != null,
  });

  const invalidateAll = () => {
    void queryClient.invalidateQueries({ queryKey: ['task-detail', selectedTaskId] });
    void queryClient.invalidateQueries({ queryKey: ['task-attempts', selectedTaskId] });
    void queryClient.invalidateQueries({ queryKey: ['tasks'] });
    void queryClient.invalidateQueries({ queryKey: ['overview'] });
  };

  const retryMutation = useMutation({
    mutationFn: (id: number) => api.retryTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} revived for retry`);
      else toast.warning(`No dead-letter task revived for #${selectedTaskId}`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const discardMutation = useMutation({
    mutationFn: (id: number) => api.discardTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} discarded`);
      else toast.warning(`No dead-letter task discarded for #${selectedTaskId}`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const runNowMutation = useMutation({
    mutationFn: (id: number) => api.runNowTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} scheduled immediately`);
      else toast.warning(`Task #${selectedTaskId} was not eligible for run-now`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const cancelMutation = useMutation({
    mutationFn: (id: number) => api.cancelTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} canceled`);
      else toast.warning(`Task #${selectedTaskId} was not queued or active`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const suspendMutation = useMutation({
    mutationFn: (id: number) => api.suspendTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} suspended`);
      else toast.warning(`Task #${selectedTaskId} was not ready or scheduled`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const resumeMutation = useMutation({
    mutationFn: (id: number) => api.resumeTask(id),
    onSuccess: (res) => {
      if (res.affected > 0) toast.success(`Task #${selectedTaskId} resumed`);
      else toast.warning(`Task #${selectedTaskId} was not suspended`);
      invalidateAll();
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;
  const checkpointEntries = task ? Object.entries(task.checkpoints) : [];
  const isDeadLetter = task?.state === 'FAILED';
  const actions = taskActions(task?.state);
  const canRunNow = actions.runNow;
  const canCancel = actions.cancel;
  const isSuspended = task?.state === 'SUSPENDED';

  return (
    <Sheet open={selectedTaskId != null} onOpenChange={(open) => !open && setSelectedTaskId(null)}>
      <SheetContent>
        <SheetHeader>
          <div className="flex items-center gap-2">
            <SheetTitle className="font-mono">
              {selectedTaskId != null ? `Task #${selectedTaskId}` : 'Task'}
            </SheetTitle>
            {task && <StatusBadge state={task.state} />}
          </div>
          <SheetDescription className="font-mono">
            {task
              ? `${task.topic} · attempt ${task.attempt}/${task.maxAttempts}`
              : isError
                ? 'Failed to load task'
                : 'Loading task details...'}
          </SheetDescription>
        </SheetHeader>

        <div className="flex-1 overflow-y-auto px-5 py-4">
          {isError ? (
            <div className="space-y-3 rounded-md border border-red-500/30 bg-red-500/10 p-4 text-xs">
              <div className="font-medium text-red-600 dark:text-red-400">
                Could not load task #{selectedTaskId}
              </div>
              <p className="font-mono text-[11px] text-muted-foreground">
                {error instanceof Error ? error.message : 'Unknown error'}
              </p>
              <Button size="sm" variant="outline" onClick={() => void refetch()}>
                Retry
              </Button>
            </div>
          ) : isLoading || !task ? (
            <div className="py-12 text-center text-xs text-muted-foreground">Loading...</div>
          ) : (
            <div className="space-y-4">
              <div className="flex flex-wrap items-center gap-2">
                {isDeadLetter && (
                  <>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!canMutate || retryMutation.isPending}
                      onClick={() => retryMutation.mutate(task.id)}
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                      Revive
                    </Button>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!canMutate || discardMutation.isPending}
                      onClick={() => discardMutation.mutate(task.id)}
                    >
                      <Trash2 className="h-3.5 w-3.5 text-red-500" />
                      Discard
                    </Button>
                  </>
                )}
                {canRunNow && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canMutate || runNowMutation.isPending}
                    onClick={() => runNowMutation.mutate(task.id)}
                  >
                    <FastForward className="h-3.5 w-3.5" />
                    Run now
                  </Button>
                )}
                {actions.suspend && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canMutate || suspendMutation.isPending}
                    onClick={() => suspendMutation.mutate(task.id)}
                  >
                    <PauseCircle className="h-3.5 w-3.5" />
                    Suspend
                  </Button>
                )}
                {actions.resume && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canMutate || resumeMutation.isPending}
                    onClick={() => resumeMutation.mutate(task.id)}
                  >
                    <PlayCircle className="h-3.5 w-3.5" />
                    Resume
                  </Button>
                )}
                {canCancel && (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canMutate || cancelMutation.isPending}
                    onClick={() => cancelMutation.mutate(task.id)}
                  >
                    <XCircle className="h-3.5 w-3.5 text-red-500" />
                    Cancel
                  </Button>
                )}
                <Button
                  size="sm"
                  variant="secondary"
                  className="ml-auto"
                  onClick={() => {
                    const id = task.id;
                    setSelectedTaskId(null);
                    void navigate({ to: '/dags', search: { taskId: String(id) } as never });
                  }}
                >
                  <GitBranch className="h-3.5 w-3.5" />
                  Lineage DAG
                </Button>
              </div>

              {task.lastError && (
                <div className="rounded-md border border-red-500/30 bg-red-500/10 p-3">
                  <div className="text-[11px] font-semibold uppercase tracking-wider text-red-600 dark:text-red-400">
                    {isSuspended ? 'Suspended because' : 'Last error'}
                  </div>
                  <pre className="mt-1 whitespace-pre-wrap break-words font-mono text-[11px] text-red-700 dark:text-red-300">
                    {task.lastError}
                  </pre>
                </div>
              )}

              <dl className="grid grid-cols-2 gap-x-4 gap-y-2 rounded-md border border-border bg-muted/20 p-3 text-xs">
                <div>
                  <dt className="text-[11px] text-muted-foreground">Priority</dt>
                  <dd className="font-mono">{task.priority}</dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Dedup key</dt>
                  <dd className="truncate font-mono">{task.dedupKey ?? '—'}</dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Locked by</dt>
                  <dd className="truncate font-mono">{task.lockedBy ?? '—'}</dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Run at</dt>
                  <dd className="font-mono" title={formatTimestamp(task.runAt)}>
                    {formatRelativeTime(task.runAt)}
                  </dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Created</dt>
                  <dd className="font-mono" title={formatTimestamp(task.createdAt)}>
                    {formatRelativeTime(task.createdAt)}
                  </dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Updated</dt>
                  <dd className="font-mono" title={formatTimestamp(task.updatedAt)}>
                    {formatRelativeTime(task.updatedAt)}
                  </dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Parent / Root</dt>
                  <dd className="flex items-center gap-2 font-mono">
                    {task.parentId ? (
                      <button
                        type="button"
                        onClick={() => setSelectedTaskId(task.parentId)}
                        className="text-primary hover:underline cursor-pointer"
                      >
                        #{task.parentId}
                      </button>
                    ) : (
                      '—'
                    )}
                    <span className="text-muted-foreground">/</span>
                    {task.rootId ? (
                      <button
                        type="button"
                        onClick={() => setSelectedTaskId(task.rootId)}
                        className="text-primary hover:underline cursor-pointer"
                      >
                        #{task.rootId}
                      </button>
                    ) : (
                      '—'
                    )}
                  </dd>
                </div>
              </dl>

              <Tabs defaultValue="payload">
                <TabsList>
                  <TabsTrigger value="payload">Payload &amp; headers</TabsTrigger>
                  <TabsTrigger value="attempts">Attempts ({attempts.length})</TabsTrigger>
                  <TabsTrigger value="checkpoints">Checkpoints ({checkpointEntries.length})</TabsTrigger>
                </TabsList>

                <TabsContent value="payload" className="space-y-3">
                  <div>
                    <div className="mb-1 text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                      Payload
                    </div>
                    <JsonCodeBlock value={task.payload} emptyLabel="No payload" />
                  </div>
                  <div>
                    <div className="mb-1 text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
                      Headers
                    </div>
                    <JsonCodeBlock value={task.headers} emptyLabel="No headers" maxHeight="max-h-40" />
                  </div>
                </TabsContent>

                <TabsContent value="attempts" className="space-y-2">
                  {attempts.length === 0 ? (
                    <div className="rounded-md border border-dashed border-border py-8 text-center text-xs text-muted-foreground">
                      No execution attempts recorded yet.
                    </div>
                  ) : (
                    attempts.map((a) => {
                      const durationMs =
                        a.finishedAt && a.startedAt
                          ? new Date(a.finishedAt).getTime() - new Date(a.startedAt).getTime()
                          : null;
                      return (
                        <div key={a.attempt} className="rounded-md border border-border bg-muted/20 p-3 text-xs">
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex items-center gap-2">
                              <span className="font-mono font-semibold">Attempt #{a.attempt}</span>
                              <StatusBadge state={a.outcome} showDot={false} />
                            </div>
                            <span className="font-mono text-[11px] text-muted-foreground">
                              {durationMs != null ? formatDurationMs(durationMs) : 'in progress'}
                            </span>
                          </div>
                          <div className="mt-1 flex items-center justify-between font-mono text-[11px] text-muted-foreground">
                            <span>node: {a.nodeId}</span>
                            <span title={formatTimestamp(a.startedAt)}>{formatRelativeTime(a.startedAt)}</span>
                          </div>
                          {a.error && (
                            <pre className="mt-2 whitespace-pre-wrap break-words rounded border border-red-500/20 bg-red-500/5 p-2 font-mono text-[11px] text-red-600 dark:text-red-400">
                              {a.error}
                            </pre>
                          )}
                        </div>
                      );
                    })
                  )}
                </TabsContent>

                <TabsContent value="checkpoints" className="space-y-2">
                  {checkpointEntries.length === 0 ? (
                    <div className="rounded-md border border-dashed border-border py-8 text-center text-xs text-muted-foreground">
                      No checkpoints saved for this task.
                    </div>
                  ) : (
                    checkpointEntries.map(([key, val]) => (
                      <div key={key} className="space-y-1">
                        <div className="font-mono text-xs font-medium">{key}</div>
                        <JsonCodeBlock value={val} maxHeight="max-h-36" />
                      </div>
                    ))
                  )}
                </TabsContent>
              </Tabs>
            </div>
          )}
        </div>
      </SheetContent>
    </Sheet>
  );
}
