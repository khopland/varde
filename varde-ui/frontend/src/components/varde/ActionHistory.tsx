import { useInfiniteQuery } from '@tanstack/react-query';
import { api } from '@/api/client';
import type { AdminAction } from '@/api/types';
import { describeAction, groupActions } from '@/lib/admin-actions';
import { formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Button } from '@/components/ui/button';

const PAGE = 50;
/** So many of an action's tasks are named. */
const MOST_TASKS = 8;

interface Props {
  /** Only what was done to this task. */
  taskId?: number;
  /** Only what was done to this topic and its tasks. */
  topic?: string;
  onOpenTask: (taskId: number) => void;
}

/** Who did what by hand, latest first: to a task, to a topic, or to anything. */
export function ActionHistory({ taskId, topic, onOpenTask }: Props) {
  const { data, error, hasNextPage, isFetchingNextPage, isPending, fetchNextPage } = useInfiniteQuery({
    queryKey: ['history', taskId ?? null, topic ?? null],
    queryFn: ({ pageParam }) => api.history({ taskId, topic, before: pageParam, limit: PAGE }),
    initialPageParam: undefined as number | undefined,
    getNextPageParam: (page: AdminAction[]) => (page.length === PAGE ? page.at(-1)?.id : undefined),
    meta: { showsItsError: true },
  });
  if (error) {
    return <p className="text-xs text-red-600 dark:text-red-400">Could not load the history: {error.message}</p>;
  }
  if (isPending) {
    return <p className="py-8 text-center text-xs text-muted-foreground">Loading...</p>;
  }
  const groups = groupActions(data.pages.flat());
  if (groups.length === 0) {
    return (
      <div className="rounded-md border border-dashed border-border py-8 text-center text-xs text-muted-foreground">
        Nobody has done anything by hand here, as far back as the history goes.
      </div>
    );
  }
  return (
    <div className="space-y-2">
      <ul className="space-y-2" aria-label="What was done by hand">
        {groups.map(({ action, calls, tasks }) => (
          <li key={action.id} className="rounded-md border border-border bg-muted/20 p-3 text-xs">
            <div className="flex items-baseline justify-between gap-4">
              <span className="font-medium">
                {describeAction({ action, calls, tasks }, taskId != null)}
                {taskId == null && topic == null && action.topic && (
                  <span className="font-mono font-normal text-muted-foreground"> · {action.topic}</span>
                )}
              </span>
              <span className="shrink-0 text-muted-foreground" title={formatTimestamp(action.at)}>
                {formatRelativeTime(action.at)}
              </span>
            </div>
            {action.detail && <p className="mt-1 wrap-anywhere">{action.detail}</p>}
            <p className="mt-1 text-muted-foreground">
              {action.who ? (
                <>
                  By <span className="font-medium text-foreground">{action.who}</span>
                </>
              ) : (
                'By someone who gave no name'
              )}
              , on node <span className="font-mono">{action.node}</span>
              {calls > 1 && `, in ${calls} steps`}
            </p>
            <Tasks action={action} total={tasks} taskId={taskId} onOpenTask={onOpenTask} />
          </li>
        ))}
      </ul>
      {hasNextPage && (
        <Button variant="outline" size="sm" disabled={isFetchingNextPage} onClick={() => void fetchNextPage()}>
          Show older
        </Button>
      )}
    </div>
  );
}

function Tasks({ action, total, taskId, onOpenTask }: Omit<Props, 'topic'> & { action: AdminAction; total: number }) {
  const link = (id: number) => (
    <button key={id} type="button" onClick={() => onOpenTask(id)} className="font-mono text-primary hover:underline cursor-pointer">
      #{id}
    </button>
  );
  if (taskId != null) {
    const [original] = action.taskIds;
    const [copy] = action.copyIds;
    if (copy == null) return null;
    return (
      <p className="mt-1 text-muted-foreground">
        {copy === taskId ? <>This task is the new one. It was {link(original)}</> : <>It went on as {link(copy)}</>}
      </p>
    );
  }
  const shown = action.taskIds.slice(0, MOST_TASKS);
  if (shown.length === 0) return null;
  return (
    <p className="mt-1 flex flex-wrap gap-x-2 text-muted-foreground">
      {shown.map(link)}
      {total > shown.length && <span>and {total - shown.length} more</span>}
    </p>
  );
}
