import { useNavigate } from '@tanstack/react-router';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, CheckCircle2, Clock, Pause, Play, RotateCcw, Server, Zap } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import { formatDurationMs, formatNumber, formatRelativeTime } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { MetricCard } from '@/components/varde/MetricCard';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { SparklineChart } from '@/components/varde/SparklineChart';

export function OverviewPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const { data: capabilities } = useQuery({
    queryKey: ['capabilities'],
    queryFn: api.capabilities,
  });

  const { data: overview, isLoading } = useQuery({
    queryKey: ['overview'],
    queryFn: api.overview,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: snapshots = [] } = useQuery({
    queryKey: ['snapshots'],
    queryFn: () => api.snapshots(undefined, 40),
    refetchInterval: refreshMs > 0 ? Math.max(refreshMs * 2, 6000) : false,
  });

  const { data: failedTasks = [] } = useQuery({
    queryKey: ['tasks', 'recent-failed'],
    queryFn: () => api.tasks({ state: 'FAILED', limit: 8 }),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const togglePause = useMutation({
    mutationFn: ({ topic, paused }: { topic: string; paused: boolean }) =>
      paused ? api.resumeTopic(topic) : api.pauseTopic(topic),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed ${vars.topic}` : `Paused ${vars.topic}`);
      void queryClient.invalidateQueries({ queryKey: ['overview'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const orderedSnapshots = [...snapshots].reverse();
  const latestSnapshot = orderedSnapshots[orderedSnapshots.length - 1];

  const goTasks = (search: Record<string, string>) => {
    void navigate({ to: '/tasks', search: search as never });
  };

  return (
    <div className="space-y-5">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Overview</h1>
          <p className="text-xs text-muted-foreground">Live queue depth, worker capacity, and recent failures.</p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={() => goTasks({ state: 'FAILED' })}>
            <AlertTriangle className="h-3.5 w-3.5 text-red-500" />
            Inspect failed ({overview?.failed ?? 0})
          </Button>
          <Button size="sm" onClick={() => void navigate({ to: '/dags' })}>
            Open DAG explorer
          </Button>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
        <MetricCard
          label="Ready"
          value={overview?.ready ?? 0}
          accent="sky"
          icon={<Clock className="h-3.5 w-3.5 text-sky-500" />}
          onClick={() => goTasks({ state: 'READY' })}
        />
        <MetricCard
          label="Running"
          value={overview?.running ?? 0}
          accent="emerald"
          icon={<Zap className="h-3.5 w-3.5 text-emerald-500" />}
          onClick={() => goTasks({ state: 'RUNNING' })}
        />
        <MetricCard
          label="Retry"
          value={overview?.retry ?? 0}
          sublabel={overview?.suspended ? `${formatNumber(overview.suspended)} suspended` : undefined}
          accent="amber"
          icon={<RotateCcw className="h-3.5 w-3.5 text-amber-500" />}
          onClick={() => goTasks({ state: 'RETRY' })}
        />
        <MetricCard
          label="Failed"
          value={overview?.failed ?? 0}
          accent="red"
          icon={<AlertTriangle className="h-3.5 w-3.5 text-red-500" />}
          onClick={() => goTasks({ state: 'FAILED' })}
        />
        <MetricCard
          label="Done"
          value={overview?.done ?? 0}
          accent="teal"
          icon={<CheckCircle2 className="h-3.5 w-3.5 text-teal-500" />}
          onClick={() => goTasks({ state: 'DONE' })}
        />
        <MetricCard
          label="Live nodes"
          value={overview?.liveNodes ?? 0}
          sublabel={overview?.pausedTopics ? `${overview.pausedTopics} paused topic(s)` : 'All topics active'}
          accent="purple"
          icon={<Server className="h-3.5 w-3.5 text-purple-500" />}
          onClick={() => void navigate({ to: '/cluster' })}
        />
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle>Ready queue trend</CardTitle>
              <CardDescription>Recent snapshots from varde_queue_snapshot</CardDescription>
            </div>
            <span className="font-mono text-xs text-muted-foreground tabular-nums">
              {latestSnapshot ? `${formatNumber(latestSnapshot.ready)} ready` : '—'}
            </span>
          </CardHeader>
          <CardContent>
            <SparklineChart points={orderedSnapshots} metric="ready" stroke="var(--status-ready)" />
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle>Oldest ready age</CardTitle>
              <CardDescription>Queue lag across sampled snapshots</CardDescription>
            </div>
            <span className="font-mono text-xs text-muted-foreground tabular-nums">
              {latestSnapshot ? formatDurationMs(latestSnapshot.oldestReadyAgeMs) : '—'}
            </span>
          </CardHeader>
          <CardContent>
            <SparklineChart points={orderedSnapshots} metric="oldestReadyAgeMs" stroke="var(--status-retry)" />
          </CardContent>
        </Card>
      </div>

      <div className="grid gap-4 lg:grid-cols-5">
        <Card className="lg:col-span-3">
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle>Topics</CardTitle>
              <CardDescription>Click any topic to filter tasks</CardDescription>
            </div>
            <Button variant="ghost" size="sm" onClick={() => void navigate({ to: '/topics' })}>
              Manage all
            </Button>
          </CardHeader>
          <CardContent className="p-0">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Topic</TableHead>
                  <TableHead className="text-right">Ready</TableHead>
                  <TableHead className="text-right">Run</TableHead>
                  <TableHead className="text-right">Retry</TableHead>
                  <TableHead className="text-right">Susp.</TableHead>
                  <TableHead className="text-right">Failed</TableHead>
                  <TableHead>Lag</TableHead>
                  <TableHead className="text-right">Control</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {isLoading ? (
                  <TableRow>
                    <TableCell colSpan={8} className="py-6 text-center text-muted-foreground">
                      Loading topics...
                    </TableCell>
                  </TableRow>
                ) : !overview || overview.topics.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={8} className="py-6 text-center text-muted-foreground">
                      No topics recorded yet.
                    </TableCell>
                  </TableRow>
                ) : (
                  overview.topics.map((t) => (
                    <TableRow key={t.topic}>
                      <TableCell>
                        <button
                          type="button"
                          onClick={() => goTasks({ topic: t.topic })}
                          className="flex items-center gap-2 font-mono font-medium text-foreground hover:text-primary cursor-pointer"
                        >
                          <span>{t.topic}</span>
                          {t.paused && <StatusBadge state="PAUSED" showDot={false} />}
                        </button>
                      </TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.ready)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.running)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums">{formatNumber(t.retry)}</TableCell>
                      <TableCell className="text-right font-mono tabular-nums text-violet-600 dark:text-violet-400">
                        {formatNumber(t.suspended)}
                      </TableCell>
                      <TableCell className="text-right font-mono tabular-nums text-red-500">
                        {formatNumber(t.failed)}
                      </TableCell>
                      <TableCell className="text-muted-foreground">{formatRelativeTime(t.oldestReadyAt)}</TableCell>
                      <TableCell className="text-right">
                        <Button
                          variant="ghost"
                          size="sm"
                          disabled={!capabilities?.canMutate || togglePause.isPending}
                          onClick={() => togglePause.mutate({ topic: t.topic, paused: t.paused })}
                        >
                          {t.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                          {t.paused ? 'Resume' : 'Pause'}
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))
                )}
              </TableBody>
            </Table>
          </CardContent>
        </Card>

        <Card className="lg:col-span-2">
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <div>
              <CardTitle>Recent failures</CardTitle>
              <CardDescription>Click a row to inspect payload and attempts</CardDescription>
            </div>
            <Button variant="ghost" size="sm" onClick={() => goTasks({ state: 'FAILED' })}>
              View all
            </Button>
          </CardHeader>
          <CardContent className="space-y-2">
            {failedTasks.length === 0 ? (
              <div className="rounded-md border border-dashed border-border py-8 text-center text-xs text-muted-foreground">
                No failed tasks right now.
              </div>
            ) : (
              failedTasks.map((task) => (
                <button
                  key={task.id}
                  type="button"
                  onClick={() => setSelectedTaskId(task.id)}
                  className="w-full rounded-md border border-border bg-muted/20 p-2.5 text-left transition-colors hover:border-red-500/40 hover:bg-muted/50 cursor-pointer"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-xs font-medium">
                      #{task.id} · {task.topic}
                    </span>
                    <span className="text-[11px] text-muted-foreground">{formatRelativeTime(task.updatedAt)}</span>
                  </div>
                  {task.lastError && (
                    <p className="mt-1 line-clamp-2 font-mono text-[11px] text-red-600 dark:text-red-400">
                      {task.lastError}
                    </p>
                  )}
                </button>
              ))
            )}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
