import { useNavigate } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Download, FastForward, GitBranch, PauseCircle, Pencil, PlayCircle, RotateCcw, Trash2, XCircle } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useCapabilities } from '@/lib/use-capabilities';
import { useAppContext } from '@/lib/app-context';
import { editPayloadBlocker, taskActions } from '@/lib/task-actions';
import { formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from '@/components/ui/sheet';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Button } from '@/components/ui/button';
import { ActionHistory } from './ActionHistory';
import { EditReviveDialog } from './EditReviveDialog';
import { StatusBadge } from './StatusBadge';
import { JsonCodeBlock } from './JsonCodeBlock';

export function TaskDetailDrawer() {
  const { selectedTaskId, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const { data: capabilities } = useCapabilities();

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
    meta: { showsItsError: true },
  });

  const { data: reasons = [] } = useQuery({
    queryKey: ['task-reasons', selectedTaskId],
    queryFn: () => api.taskReasons(selectedTaskId!),
    enabled: task != null && !isError, // or a task that is gone is an error of these as well
  });

  const { data: attempts = [] } = useQuery({
    queryKey: ['task-attempts', selectedTaskId],
    queryFn: () => api.taskAttempts(selectedTaskId!),
    enabled: task != null && !isError, // or a task that is gone is an error of these as well
  });

  const invalidateAll = () => {
    void queryClient.invalidateQueries({ queryKey: ['task-detail', selectedTaskId] });
    void queryClient.invalidateQueries({ queryKey: ['task-reasons', selectedTaskId] });
    void queryClient.invalidateQueries({ queryKey: ['task-attempts', selectedTaskId] });
    void queryClient.invalidateQueries({ queryKey: ['history'] });
    void queryClient.invalidateQueries({ queryKey: ['tasks'] });
    void queryClient.invalidateQueries({ queryKey: ['overview'] });
  };

  /** One task action: toasts whether it changed the task, then refreshes what it may have changed. */
  const useTaskAction = (
    run: (id: number) => Promise<{ affected: number }>,
    done: (id: number) => string,
    notDone: (id: number) => string,
  ) =>
    useMutation({
      mutationFn: (id: number) => run(id),
      onSuccess: (res, id) => {
        if (res.affected > 0) toast.success(done(id));
        else toast.warning(notDone(id));
        invalidateAll();
      },
      onError: (err: Error) => toast.error(err.message),
    });

  const retryMutation = useTaskAction(
    api.retryTask,
    (id) => `Task #${id} revived for retry`,
    (id) => `No dead-letter task revived for #${id}`,
  );
  const discardMutation = useTaskAction(
    api.discardTask,
    (id) => `Task #${id} discarded`,
    (id) => `No dead-letter task discarded for #${id}`,
  );
  const runNowMutation = useTaskAction(
    api.runNowTask,
    (id) => `Task #${id} scheduled immediately`,
    (id) => `Task #${id} was not eligible for run-now`,
  );
  const cancelMutation = useTaskAction(
    api.cancelTask,
    (id) => `Task #${id} canceled`,
    (id) => `Task #${id} was not queued or active`,
  );
  const suspendMutation = useTaskAction(
    api.suspendTask,
    (id) => `Task #${id} suspended`,
    (id) => `Task #${id} was not ready or scheduled`,
  );
  const resumeMutation = useTaskAction(
    api.resumeTask,
    (id) => `Task #${id} resumed`,
    (id) => `Task #${id} was not suspended`,
  );

  const canMutate = capabilities?.canMutate ?? false;
  const canSeePayloads = capabilities?.seesPayloads ?? false;
  const isDeadLetter = task?.state === 'FAILED';
  const [editing, setEditing] = useState(false);
  const [exporting, setExporting] = useState(false);
  const editBlocker = editPayloadBlocker(task, capabilities);
  const actions = taskActions(task?.state);
  const canRunNow = actions.runNow;
  const canCancel = actions.cancel;
  const isSuspended = task?.state === 'SUSPENDED';

  const handleExport = async (id: number) => {
    setExporting(true);
    try {
      const json = await api.exportTask(id);
      const blob = new Blob([json], { type: 'application/json' });
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = `varde-repro-task-${id}.json`;
      document.body.appendChild(link);
      link.click();
      link.remove();
      URL.revokeObjectURL(url);
      toast.success(`Exported repro bundle for task #${id}`);
    } catch (err) {
      toast.error(err instanceof Error ? err.message : 'Failed to export repro bundle');
    } finally {
      setExporting(false);
    }
  };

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
              ? `${task.topic} · attempt ${task.attempt}`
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
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={editBlocker != null}
                      title={editBlocker ?? 'Edit the payload and revive with it'}
                      onClick={() => setEditing(true)}
                    >
                      <Pencil className="h-3.5 w-3.5" />
                      Edit &amp; revive
                    </Button>
                    {editBlocker == null && (
                      <EditReviveDialog
                        task={task}
                        open={editing}
                        onOpenChange={setEditing}
                        onRevived={(newId) => {
                          invalidateAll();
                          setSelectedTaskId(newId);
                        }}
                      />
                    )}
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
                  variant="outline"
                  className="ml-auto"
                  disabled={!canSeePayloads || exporting}
                  title={
                    canSeePayloads
                      ? 'Download self-contained JSON repro bundle for TestTask.fromExport(...)'
                      : 'Requires payload visibility permission'
                  }
                  onClick={() => void handleExport(task.id)}
                >
                  <Download className="h-3.5 w-3.5" />
                  Export repro
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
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

              {task.completedAt == null && reasons.length > 0 && (
                <div className="rounded-md border border-border bg-muted/20 p-3 text-xs">
                  <div className="text-[11px] font-semibold uppercase tracking-wider text-muted-foreground">
                    What it waits for
                  </div>
                  <ul className="mt-1 space-y-1">
                    {reasons.map((reason) => (
                      <li key={reason.cause}>
                        {reason.message}
                        {reason.taskId != null && (
                          <button
                            type="button"
                            onClick={() => setSelectedTaskId(reason.taskId)}
                            className="ml-1 font-mono text-primary hover:underline cursor-pointer"
                          >
                            #{reason.taskId}
                          </button>
                        )}
                      </li>
                    ))}
                  </ul>
                </div>
              )}

              <dl className="grid grid-cols-2 gap-x-4 gap-y-2 rounded-md border border-border bg-muted/20 p-3 text-xs">
                <div>
                  <dt className="text-[11px] text-muted-foreground">Priority</dt>
                  <dd className="font-mono">{task.priority}</dd>
                </div>
                <div>
                  <dt className="text-[11px] text-muted-foreground">Identifier</dt>
                  <dd className="truncate font-mono">{task.identifier ?? '—'}</dd>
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
                  <dt className="text-[11px] text-muted-foreground">Finished</dt>
                  <dd className="font-mono" title={task.completedAt ? formatTimestamp(task.completedAt) : undefined}>
                    {task.completedAt ? formatRelativeTime(task.completedAt) : '—'}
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
                  <TabsTrigger value="attempts">Failed attempts ({attempts.length})</TabsTrigger>
                  <TabsTrigger value="history">History</TabsTrigger>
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
                      No failed attempts.
                    </div>
                  ) : (
                    attempts.map((a) => {
                      return (
                        <div key={a.attempt} className="rounded-md border border-border bg-muted/20 p-3 text-xs">
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex items-center gap-2">
                              <span className="font-mono font-semibold">Attempt #{a.attempt}</span>
                              <StatusBadge state={a.outcome} showDot={false} />
                            </div>
                          </div>
                          <div className="mt-1 flex items-center justify-between font-mono text-[11px] text-muted-foreground">
                            <span>node: {a.nodeId}</span>
                            <span title={formatTimestamp(a.failedAt)}>failed {formatRelativeTime(a.failedAt)}</span>
                          </div>
                          {a.error && (
                            <pre className="mt-2 whitespace-pre-wrap break-words rounded border border-red-500/20 bg-red-500/5 p-2 font-mono text-[11px] text-red-600 dark:text-red-400">
                              {a.error}
                            </pre>
                          )}
                          {a.trace && (
                            <details className="mt-2">
                              <summary className="cursor-pointer text-[11px] text-muted-foreground">Stack trace</summary>
                              <pre className="mt-1 max-h-80 overflow-auto rounded border border-border bg-muted/40 p-2 font-mono text-[11px]">
                                {a.trace}
                              </pre>
                            </details>
                          )}
                        </div>
                      );
                    })
                  )}
                </TabsContent>

                <TabsContent value="history">
                  <ActionHistory taskId={task.id} onOpenTask={setSelectedTaskId} />
                </TabsContent>
              </Tabs>
            </div>
          )}
        </div>
      </SheetContent>
    </Sheet>
  );
}
