import type { SnapshotPoint } from '@/api/types';

export function SparklineChart({
  points,
  metric,
  stroke = 'var(--status-ready)',
  height = 84,
}: {
  points: SnapshotPoint[];
  metric: 'ready' | 'running' | 'failed' | 'oldestReadyAgeMs';
  stroke?: string;
  height?: number;
}) {
  if (points.length < 2) {
    return (
      <div
        className="flex items-center justify-center rounded-md border border-dashed border-border text-xs text-muted-foreground"
        style={{ height }}
      >
        Waiting for snapshot samples
      </div>
    );
  }

  const width = 420;
  const padX = 6;
  const padY = 8;
  const values = points.map((p) => p[metric]);
  const maxVal = Math.max(...values, 1);
  const minVal = Math.min(...values, 0);
  const span = Math.max(maxVal - minVal, 1);

  const coords = values.map((v, idx) => {
    const x = padX + (idx / (values.length - 1)) * (width - padX * 2);
    const y = height - padY - ((v - minVal) / span) * (height - padY * 2);
    return { x, y };
  });

  const linePath = coords.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${coords[coords.length - 1].x.toFixed(1)},${height - padY} L${coords[0].x.toFixed(1)},${height - padY} Z`;

  return (
    <svg viewBox={`0 0 ${width} ${height}`} className="w-full overflow-visible" style={{ height }}>
      <defs>
        <linearGradient id={`grad-${metric}`} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={stroke} stopOpacity="0.28" />
          <stop offset="100%" stopColor={stroke} stopOpacity="0.01" />
        </linearGradient>
      </defs>
      <path d={areaPath} fill={`url(#grad-${metric})`} />
      <path d={linePath} fill="none" stroke={stroke} strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" />
      <circle
        cx={coords[coords.length - 1].x}
        cy={coords[coords.length - 1].y}
        r="3"
        fill={stroke}
      />
    </svg>
  );
}
