import { Badge, type BadgeProps } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

const STATE_VARIANT: Record<string, BadgeProps['variant']> = {
  READY: 'ready',
  OPEN: 'ready',
  PENDING: 'ready',
  RUNNING: 'running',
  ACTIVE: 'running',
  LIVE: 'running',
  RETRY: 'retry',
  WAITING: 'retry',
  COMPENSATING: 'retry',
  FAILED: 'failed',
  ERROR: 'failed',
  INVALID: 'failed',
  STUCK: 'failed',
  TIMED_OUT: 'failed',
  COMPENSATION_FAILED: 'failed',
  STALE: 'canceled',
  DONE: 'done',
  COMPLETED: 'done',
  OK: 'done',
  CANCELED: 'canceled',
  CANCELLED: 'canceled',
  TERMINATED: 'canceled',
  SKIPPED: 'canceled',
  PAUSED: 'paused',
  SUSPENDED: 'paused',
  SEALED: 'running',
};

const STATE_DOT: Record<string, string> = {
  READY: 'bg-sky-500',
  OPEN: 'bg-sky-500',
  RUNNING: 'bg-emerald-500 animate-pulse',
  ACTIVE: 'bg-emerald-500',
  LIVE: 'bg-emerald-500',
  RETRY: 'bg-amber-500',
  WAITING: 'bg-amber-500',
  COMPENSATING: 'bg-amber-500 animate-pulse',
  FAILED: 'bg-red-500',
  ERROR: 'bg-red-500',
  STUCK: 'bg-red-500',
  TIMED_OUT: 'bg-red-500',
  COMPENSATION_FAILED: 'bg-red-500',
  DONE: 'bg-teal-500',
  COMPLETED: 'bg-teal-500',
  OK: 'bg-teal-500',
  CANCELED: 'bg-zinc-400',
  CANCELLED: 'bg-zinc-400',
  TERMINATED: 'bg-zinc-400',
  SKIPPED: 'bg-zinc-400',
  PAUSED: 'bg-purple-500',
  SUSPENDED: 'bg-violet-500',
  SEALED: 'bg-emerald-500',
};

export function StatusBadge({
  state,
  className,
  showDot = true,
}: {
  state: string;
  className?: string;
  showDot?: boolean;
}) {
  const key = state.toUpperCase();
  const variant = STATE_VARIANT[key] ?? 'outline';
  const dot = STATE_DOT[key] ?? 'bg-muted-foreground';
  return (
    <Badge variant={variant} className={cn('font-mono uppercase', className)}>
      {showDot && <span className={cn('h-1.5 w-1.5 rounded-full', dot)} />}
      {state}
    </Badge>
  );
}
