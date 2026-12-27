import * as React from 'react';
import {
  Background,
  Controls,
  Handle,
  MiniMap,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from '@xyflow/react';
import { ArrowDown, ArrowRight } from 'lucide-react';
import { layoutDag, type DagNodeData, type LayoutDirection } from '@/lib/dag-layout';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { StatusBadge } from './StatusBadge';

const BORDER_BY_STATE: Record<string, string> = {
  READY: 'border-l-sky-500',
  OPEN: 'border-l-sky-500',
  RUNNING: 'border-l-emerald-500',
  RETRY: 'border-l-amber-500',
  WAITING: 'border-l-amber-500',
  SUSPENDED: 'border-l-violet-500',
  FAILED: 'border-l-red-500',
  DONE: 'border-l-teal-500',
  COMPLETED: 'border-l-teal-500',
  CANCELED: 'border-l-zinc-400',
};

function VardeNode({ data, selected, sourcePosition, targetPosition }: NodeProps<Node<DagNodeData>>) {
  const key = data.state.toUpperCase();
  const stripe = BORDER_BY_STATE[key] ?? 'border-l-primary';

  return (
    <div
      className={cn(
        'w-[236px] rounded-md border border-border border-l-4 bg-card px-3 py-2 text-left shadow-xs transition-all',
        stripe,
        selected && 'ring-2 ring-primary',
      )}
    >
      <Handle type="target" position={targetPosition ?? Position.Left} className="!h-2 !w-2 !border-border !bg-muted-foreground" />
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="truncate font-mono text-xs font-semibold text-foreground">{data.title}</div>
          {data.subtitle && (
            <div className="truncate font-mono text-[10px] text-muted-foreground">{data.subtitle}</div>
          )}
        </div>
        <StatusBadge state={data.state} showDot={false} className="shrink-0 px-1.5 py-0 text-[9px]" />
      </div>

      {data.progress != null && (
        <div className="mt-2 h-1 w-full overflow-hidden rounded-full bg-muted">
          <div
            className="h-full rounded-full bg-primary"
            style={{ width: `${Math.min(100, Math.max(0, data.progress))}%` }}
          />
        </div>
      )}

      {data.error ? (
        <div className="mt-1.5 truncate font-mono text-[10px] text-red-500">{data.error}</div>
      ) : data.meta ? (
        <div className="mt-1.5 truncate font-mono text-[10px] text-muted-foreground">{data.meta}</div>
      ) : null}

      <Handle type="source" position={sourcePosition ?? Position.Right} className="!h-2 !w-2 !border-border !bg-muted-foreground" />
    </div>
  );
}

const nodeTypes = { varde: VardeNode };

export function DagCanvas({
  rawNodes,
  rawEdges,
  onNodeSelect,
  height = 'h-[480px]',
  emptyMessage = 'No graph nodes to display.',
}: {
  rawNodes: Node<DagNodeData>[];
  rawEdges: Edge[];
  onNodeSelect?: (data: DagNodeData) => void;
  height?: string;
  emptyMessage?: string;
}) {
  const [direction, setDirection] = React.useState<LayoutDirection>('LR');
  const [nodes, setNodes] = React.useState<Node<DagNodeData>[]>([]);
  const [edges, setEdges] = React.useState<Edge[]>([]);

  React.useEffect(() => {
    let active = true;
    void layoutDag(rawNodes, rawEdges, direction).then((res) => {
      if (!active) return;
      setNodes(res.nodes);
      setEdges(res.edges);
    });
    return () => {
      active = false;
    };
  }, [rawNodes, rawEdges, direction]);

  if (rawNodes.length === 0) {
    return (
      <div
        className={cn(
          'flex items-center justify-center rounded-lg border border-dashed border-border bg-muted/20 text-xs text-muted-foreground',
          height,
        )}
      >
        {emptyMessage}
      </div>
    );
  }

  return (
    <div className={cn('relative w-full overflow-hidden rounded-lg border border-border bg-muted/20', height)}>
      <div className="absolute right-3 top-3 z-10 flex items-center gap-1 rounded-md border border-border bg-card/90 p-0.5 backdrop-blur">
        <Button
          type="button"
          size="sm"
          variant={direction === 'LR' ? 'secondary' : 'ghost'}
          className="h-6 px-2 text-[11px]"
          onClick={() => setDirection('LR')}
        >
          <ArrowRight className="h-3 w-3" />
          LR
        </Button>
        <Button
          type="button"
          size="sm"
          variant={direction === 'TB' ? 'secondary' : 'ghost'}
          className="h-6 px-2 text-[11px]"
          onClick={() => setDirection('TB')}
        >
          <ArrowDown className="h-3 w-3" />
          TB
        </Button>
      </div>

      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.2 }}
        minZoom={0.25}
        maxZoom={1.8}
        onNodeClick={(_evt, node) => onNodeSelect?.(node.data)}
      >
        <Background gap={18} size={1} color="var(--border)" />
        <Controls showInteractive={false} />
        <MiniMap
          pannable
          zoomable
          nodeColor={(n) => {
            const st = String((n.data as DagNodeData)?.state ?? '').toUpperCase();
            if (st === 'FAILED') return '#ef4444';
            if (st === 'RUNNING') return '#10b981';
            if (st === 'RETRY' || st === 'WAITING') return '#f59e0b';
            if (st === 'DONE' || st === 'COMPLETED') return '#14b8a6';
            return '#0ea5e9';
          }}
        />
      </ReactFlow>
    </div>
  );
}
