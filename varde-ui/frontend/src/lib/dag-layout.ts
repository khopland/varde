import type { Edge, Node } from '@xyflow/react';

export type LayoutDirection = 'LR' | 'TB';

let elkPromise: Promise<InstanceType<(typeof import('elkjs/lib/elk.bundled.js'))['default']>> | null = null;

function getElk() {
  if (!elkPromise) {
    elkPromise = import('elkjs/lib/elk.bundled.js').then(({ default: ELK }) => new ELK());
  }
  return elkPromise;
}

export interface DagNodeData extends Record<string, unknown> {
  title: string;
  subtitle?: string;
  state: string;
  meta?: string;
  progress?: number | null;
  error?: string | null;
  kind?: 'task' | 'batch' | 'step' | 'flow' | 'wait';
  taskId?: number | null;
  runId?: string | null;
  /** The step of a workflow run that the node shows, as its `TimelineItem.key`. */
  stepKey?: string | null;
}

export async function layoutDag(
  nodes: Node<DagNodeData>[],
  edges: Edge[],
  direction: LayoutDirection = 'LR',
): Promise<{ nodes: Node<DagNodeData>[]; edges: Edge[] }> {
  if (nodes.length === 0) return { nodes: [], edges: [] };

  const nodeWidth = 236;
  const nodeHeight = 84;

  const graph = {
    id: 'root',
    layoutOptions: {
      'elk.algorithm': 'layered',
      'elk.direction': direction === 'LR' ? 'RIGHT' : 'DOWN',
      'elk.spacing.nodeNode': '36',
      'elk.layered.spacing.nodeNodeBetweenLayers': '68',
      'elk.layered.nodePlacement.strategy': 'SIMPLE',
    },
    children: nodes.map((n) => ({
      id: n.id,
      width: nodeWidth,
      height: nodeHeight,
    })),
    edges: edges.map((e) => ({
      id: e.id,
      sources: [e.source],
      targets: [e.target],
    })),
  };

  try {
    const elk = await getElk();
    const laidOut = await elk.layout(graph);
    const positions = new Map<string, { x: number; y: number }>();
    for (const child of laidOut.children ?? []) {
      positions.set(child.id, { x: child.x ?? 0, y: child.y ?? 0 });
    }
    return {
      nodes: nodes.map((n) => ({
        ...n,
        position: positions.get(n.id) ?? { x: 0, y: 0 },
      })),
      edges,
    };
  } catch {
    return {
      nodes: nodes.map((n, idx) => ({
        ...n,
        position: { x: (idx % 4) * 260, y: Math.floor(idx / 4) * 120 },
      })),
      edges,
    };
  }
}
