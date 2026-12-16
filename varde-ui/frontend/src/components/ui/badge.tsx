import * as React from 'react';
import { cva, type VariantProps } from 'class-variance-authority';
import { cn } from '@/lib/utils';

const badgeVariants = cva(
  'inline-flex items-center gap-1 rounded-md border px-2 py-0.5 text-[11px] font-medium tracking-wide transition-colors',
  {
    variants: {
      variant: {
        default: 'border-transparent bg-primary text-primary-foreground',
        secondary: 'border-transparent bg-secondary text-secondary-foreground',
        outline: 'border-border text-foreground bg-transparent',
        destructive: 'border-red-500/30 bg-red-500/12 text-red-600 dark:text-red-400',
        ready: 'border-sky-500/30 bg-sky-500/12 text-sky-700 dark:text-sky-300',
        running: 'border-emerald-500/30 bg-emerald-500/12 text-emerald-700 dark:text-emerald-300',
        retry: 'border-amber-500/30 bg-amber-500/12 text-amber-700 dark:text-amber-300',
        failed: 'border-red-500/30 bg-red-500/12 text-red-700 dark:text-red-300',
        done: 'border-teal-500/30 bg-teal-500/12 text-teal-700 dark:text-teal-300',
        canceled: 'border-zinc-500/30 bg-zinc-500/12 text-zinc-600 dark:text-zinc-400',
        paused: 'border-purple-500/30 bg-purple-500/12 text-purple-700 dark:text-purple-300',
      },
    },
    defaultVariants: {
      variant: 'outline',
    },
  },
);

export interface BadgeProps extends React.HTMLAttributes<HTMLSpanElement>, VariantProps<typeof badgeVariants> {}

export function Badge({ className, variant, ...props }: BadgeProps) {
  return <span className={cn(badgeVariants({ variant }), className)} {...props} />;
}
