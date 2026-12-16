import * as React from 'react';
import { useSearch } from '@tanstack/react-router';
import { useQuery } from '@tanstack/react-query';
import { MarkerType, type Edge, type Node } from '@xyflow/react';
import { GitBranch, Layers, Search } from 'lucide-react';
import { api } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import type { DagNodeData } from '@/lib/dag-layout';
import { formatRelativeTime } from '@/lib/utils';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { DagCanvas } from '@/components/varde/DagCanvas';
import { StatusBadge } from '@/components/varde/StatusBadge';

export function DagsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const search = useSearch({ strict: false }) as { tab?: string; taskId?: string; batchId?: string };

  const [tab, setTab] = React.useState(search.tab === 'batches' ? 'batches' : 'lineage');
  const [taskIdInput, setTaskIdInput] = React.useState(search.taskId ?? '');
  const [activeTaskId, setActiveTaskId] = React.useState<number | null>(
    search.taskId && /^\d+$/.test(search.taskId) ? Number(search.taskId) : null,
  );
  const [selectedBatchId, setSelectedBatchId] = React.useState<number | null>(
    search.batchId && /^\d+$/.test(search.batchId) ? Number(search.batchId) : null,
  );

  React.useEffect(() => {
    if (search.tab === 'batches') setTab('batches');
    if (search.taskId && /^\d+$/.test(search.taskId)) {
      setTaskIdInput(search.taskId);
      setActiveTaskId(Number(search.taskId));
      setTab('lineage');
    }
    if (search.batchId && /^\d+$/.test(search.batchId)) {
      setSelectedBatchId(Number(search.batchId));
      setTab('batches');
    }
  }, [search.tab, search.taskId, search.batchId]);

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

  const { data: batches = [] } = useQuery({
    queryKey: ['batches'],
    queryFn: () => api.batches(undefined, 50),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  React.useEffect(() => {
    if (selectedBatchId == null && batches.length > 0) {
      setSelectedBatchId(batches[0].id);
    }
  }, [selectedBatchId, batches]);

  const { data: batchDetail } = useQuery({
    queryKey: ['batch-detail', selectedBatchId],
    queryFn: () => api.batchDetail(selectedBatchId!),
    enabled: selectedBatchId != null,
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
        progress: t.progress,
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

  const batchGraph = React.useMemo(() => {
    if (!batchDetail) return { nodes: [], edges: [] };
    const { batch, children } = batchDetail;
    const callbackNodeId = `batch-cb-${batch.id}`;

    const nodes: Node<DagNodeData>[] = [
      ...children.map((t) => ({
        id: `child-${t.id}`,
        type: 'varde',
        position: { x: 0, y: 0 },
        data: {
          title: `#${t.id} · ${t.topic}`,
          subtitle: `attempt ${t.attempt}/${t.maxAttempts}`,
          state: t.state,
          meta: t.lockedBy ?? formatRelativeTime(t.updatedAt),
          progress: t.progress,
          error: t.lastError,
          kind: 'task' as const,
          taskId: t.id,
        },
      })),
      {
        id: callbackNodeId,
        type: 'varde',
        position: { x: 0, y: 0 },
        data: {
          title: `Callback · ${batch.callbackTopic}`,
          subtitle: batch.callbackTaskId ? `Task #${batch.callbackTaskId}` : 'Waiting for fan-in',
          state: batch.state,
          meta: `${batch.completed}/${batch.total} done (${batch.failed} failed)`,
          progress: batch.total > 0 ? Math.round((batch.completed / batch.total) * 100) : 0,
          kind: 'batch',
          taskId: batch.callbackTaskId,
        },
      },
    ];

    const edges: Edge[] = children.map((t) => ({
      id: `be-${t.id}-${batch.id}`,
      source: `child-${t.id}`,
      target: callbackNodeId,
      animated: t.state === 'RUNNING',
      markerEnd: { type: MarkerType.ArrowClosed, width: 16, height: 16 },
      style: { stroke: t.state === 'FAILED' ? '#ef4444' : 'var(--muted-foreground)', strokeWidth: 1.5 },
    }));

    return { nodes, edges };
  }, [batchDetail]);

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
        <h1 className="text-lg font-semibold tracking-tight">DAGs &amp; batches</h1>
        <p className="text-xs text-muted-foreground">
          Explore parent-child task lineage trees and fan-in batch convergence graphs. Click any node to inspect.
        </p>
      </div>

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList>
          <TabsTrigger value="lineage" className="gap-1.5">
            <GitBranch className="h-3.5 w-3.5" />
            Task lineage
          </TabsTrigger>
          <TabsTrigger value="batches" className="gap-1.5">
            <Layers className="h-3.5 w-3.5" />
            Fan-in batches ({batches.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="lineage" className="space-y-3">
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
        </TabsContent>

        <TabsContent value="batches">
          <div className="grid gap-4 lg:grid-cols-12">
            <Card className="lg:col-span-4">
              <CardHeader>
                <CardTitle>Batches</CardTitle>
                <CardDescription>Select a batch to view fan-in convergence</CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                {batches.length === 0 ? (
                  <div className="py-8 text-center text-xs text-muted-foreground">No batches found.</div>
                ) : (
                  batches.map((b) => {
                    const pct = b.total > 0 ? Math.round((b.completed / b.total) * 100) : 0;
                    const active = selectedBatchId === b.id;
                    return (
                      <button
                        key={b.id}
                        type="button"
                        onClick={() => setSelectedBatchId(b.id)}
                        className={`w-full rounded-md border p-3 text-left transition-colors cursor-pointer ${
                          active ? 'border-primary bg-accent/50' : 'border-border bg-muted/20 hover:bg-muted/40'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-mono text-xs font-semibold">
                            Batch #{b.id} · {b.callbackTopic}
                          </span>
                          <StatusBadge state={b.state} showDot={false} />
                        </div>
                        <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-muted">
                          <div className="h-full rounded-full bg-primary" style={{ width: `${pct}%` }} />
                        </div>
                        <div className="mt-1.5 flex items-center justify-between font-mono text-[11px] text-muted-foreground">
                          <span>
                            {b.completed}/{b.total} done {b.failed > 0 ? `· ${b.failed} failed` : ''}
                          </span>
                          <span>{formatRelativeTime(b.createdAt)}</span>
                        </div>
                      </button>
                    );
                  })
                )}
              </CardContent>
            </Card>

            <div className="lg:col-span-8">
              <DagCanvas
                rawNodes={batchGraph.nodes}
                rawEdges={batchGraph.edges}
                height="h-[540px]"
                emptyMessage="Select a batch to inspect its fan-in children and callback."
                onNodeSelect={(data) => {
                  if (data.taskId != null) setSelectedTaskId(data.taskId);
                }}
              />
            </div>
          </div>
        </TabsContent>
      </Tabs>
    </div>
  );
}
