import * as React from 'react';
import { Card, CardContent } from '@/components/ui/card';
import { cn, formatNumber } from '@/lib/utils';

export function MetricCard({
  label,
  value,
  sublabel,
  accent,
  icon,
  onClick,
}: {
  label: string;
  value: number | string;
  sublabel?: string;
  accent?: 'sky' | 'emerald' | 'amber' | 'red' | 'teal' | 'purple' | 'zinc';
  icon?: React.ReactNode;
  onClick?: () => void;
}) {
  const accentBar: Record<NonNullable<typeof accent>, string> = {
    sky: 'bg-sky-500',
    emerald: 'bg-emerald-500',
    amber: 'bg-amber-500',
    red: 'bg-red-500',
    teal: 'bg-teal-500',
    purple: 'bg-purple-500',
    zinc: 'bg-zinc-400',
  };

  return (
    <Card
      onClick={onClick}
      className={cn(
        'relative overflow-hidden transition-colors',
        onClick && 'cursor-pointer hover:border-primary/40 hover:bg-accent/30',
      )}
    >
      {accent && <div className={cn('absolute inset-x-0 top-0 h-0.5', accentBar[accent])} />}
      <CardContent className="p-3.5">
        <div className="flex items-center justify-between text-[11px] font-medium uppercase tracking-wider text-muted-foreground">
          <span>{label}</span>
          {icon}
        </div>
        <div className="mt-1.5 font-mono text-2xl font-semibold tracking-tight tabular-nums">
          {typeof value === 'number' ? formatNumber(value) : value}
        </div>
        {sublabel && <div className="mt-0.5 text-[11px] text-muted-foreground">{sublabel}</div>}
      </CardContent>
    </Card>
  );
}
