import * as React from 'react';
import { useSearch } from '@tanstack/react-router';
import { useQuery } from '@tanstack/react-query';
import { MarkerType, type Edge, type Node } from '@xyflow/react';
import { Search } from 'lucide-react';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import type { DagNodeData } from '@/lib/dag-layout';
import { formatRelativeTime } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { DagCanvas } from '@/components/varde/DagCanvas';

export function DagsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const search = useSearch({ strict: false }) as { taskId?: string };

  const [taskIdInput, setTaskIdInput] = React.useState(search.taskId ?? '');
  const [activeTaskId, setActiveTaskId] = React.useState<number | null>(
    search.taskId && /^\d+$/.test(search.taskId) ? Number(search.taskId) : null,
  );

  React.useEffect(() => {
    if (search.taskId && /^\d+$/.test(search.taskId)) {
      setTaskIdInput(search.taskId);
      setActiveTaskId(Number(search.taskId));
    }
  }, [search.taskId]);

  const { data: recentTasks = [] } = useQuery({
    queryKey: ['tasks', 'dag-seeds'],
    queryFn: () => api.tasks({ limit: 25 }),
  });

  React.useEffect(() => {
    if (activeTaskId == null && recentTasks.length > 0) {
      const withTree = recentTasks.find((t) => t.parentId != null) ?? recentTasks[0];
      setActiveTaskId(withTree.id);
      setTaskIdInput(String(withTree.id));
    }
  }, [activeTaskId, recentTasks]);

  const { data: treeTasks = [] } = useQuery({
    queryKey: ['task-tree', activeTaskId],
    queryFn: () => api.taskTree(activeTaskId!),
    enabled: activeTaskId != null,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const lineageGraph = React.useMemo(() => {
    const nodes: Node<DagNodeData>[] = treeTasks.map((t) => ({
      id: `task-${t.id}`,
      type: 'varde',
      position: { x: 0, y: 0 },
      data: {
        title: `#${t.id} · ${t.topic}`,
        subtitle: t.dedupKey ?? `attempt ${t.attempt}/${t.maxAttempts}`,
        state: t.state,
        meta: t.lockedBy ? `worker: ${t.lockedBy}` : formatRelativeTime(t.updatedAt),
        error: t.lastError,
        kind: 'task',
        taskId: t.id,
      },
    }));

    const idSet = new Set(treeTasks.map((t) => t.id));
    const edges: Edge[] = treeTasks
      .filter((t) => t.parentId != null && idSet.has(t.parentId))
      .map((t) => ({
        id: `e-${t.parentId}-${t.id}`,
        source: `task-${t.parentId}`,
        target: `task-${t.id}`,
        animated: t.state === 'RUNNING' || t.state === 'RETRY',
        markerEnd: { type: MarkerType.ArrowClosed, width: 16, height: 16 },
        style: { stroke: t.state === 'FAILED' ? '#ef4444' : 'var(--muted-foreground)', strokeWidth: 1.5 },
      }));

    return { nodes, edges };
  }, [treeTasks]);

  const rootSeeds = React.useMemo(() => {
    const seen = new Set<number>();
    const out = [];
    for (const t of recentTasks) {
      const root = t.rootId ?? t.id;
      if (!seen.has(root)) {
        seen.add(root);
        out.push(t);
      }
      if (out.length >= 6) break;
    }
    return out;
  }, [recentTasks]);

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold tracking-tight">Task lineage</h1>
        <p className="text-xs text-muted-foreground">
          Explore parent-child task lineage trees. Click any node to inspect.
        </p>
      </div>

      <div className="space-y-3">
        <div className="flex flex-wrap items-center gap-2">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              if (/^\d+$/.test(taskIdInput.trim())) {
                setActiveTaskId(Number(taskIdInput.trim()));
              }
            }}
            className="flex items-center gap-2"
          >
            <div className="relative w-48">
              <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
              <Input
                value={taskIdInput}
                onChange={(e) => setTaskIdInput(e.target.value)}
                placeholder="Task ID (e.g. 1001)"
                className="pl-8 font-mono text-xs"
              />
            </div>
            <Button type="submit" size="sm">
              Load DAG
            </Button>
          </form>

          <div className="flex flex-wrap items-center gap-1.5 text-xs">
            <span className="text-muted-foreground">Recent trees:</span>
            {rootSeeds.map((seed) => (
              <Button
                key={seed.id}
                type="button"
                size="sm"
                variant={activeTaskId === seed.id ? 'secondary' : 'outline'}
                className="h-7 font-mono text-[11px]"
                onClick={() => {
                  setActiveTaskId(seed.id);
                  setTaskIdInput(String(seed.id));
                }}
              >
                #{seed.rootId ?? seed.id} · {seed.topic}
              </Button>
            ))}
          </div>
        </div>

        <DagCanvas
          rawNodes={lineageGraph.nodes}
          rawEdges={lineageGraph.edges}
          height="h-[540px]"
          emptyMessage="Enter a task ID above to visualize its parent-child lineage tree."
          onNodeSelect={(data) => {
            if (data.taskId != null) setSelectedTaskId(data.taskId);
          }}
        />
      </div>
    </div>
  );
}
