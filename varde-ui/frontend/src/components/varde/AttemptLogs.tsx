import type { AttemptSummary } from '@/api/types';
import { cn } from '@/lib/utils';

const levelColors: Record<string, string> = {
  ERROR: 'text-red-600 dark:text-red-400',
  WARN: 'text-amber-600 dark:text-amber-400',
};

/** The time of day in the browser's time zone, with milliseconds. */
function timeOfDay(at: string): string {
  const date = new Date(at);
  const pad = (n: number, length = 2) => String(n).padStart(length, '0');
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`;
}

/** The last lines that a failed attempt logged. */
export function AttemptLogs({ attempt }: { attempt: AttemptSummary }) {
  if (attempt.logsHidden) {
    return <p className="mt-2 text-[11px] text-muted-foreground">It has log lines, but only those who may see payloads can read them.</p>;
  }
  if (attempt.logs.length === 0) {
    return null;
  }
  return (
    <details className="mt-2" open>
      <summary className="cursor-pointer text-[11px] text-muted-foreground">
        Last {attempt.logs.length === 1 ? 'log line' : `${attempt.logs.length} log lines`}
      </summary>
      <ol className="mt-1 max-h-80 overflow-auto rounded border border-border bg-muted/40 p-2 font-mono text-[11px]">
        {attempt.logs.map((line, i) => (
          <li key={i} className="whitespace-pre-wrap break-words">
            <time dateTime={line.at} title={line.at} className="text-muted-foreground">
              {timeOfDay(line.at)}
            </time>{' '}
            <span className={cn('font-semibold', levelColors[line.level])}>{line.level}</span>{' '}
            <span className="text-muted-foreground" title={line.logger}>
              {line.logger.slice(line.logger.lastIndexOf('.') + 1)}
            </span>{' '}
            {line.message}
          </li>
        ))}
      </ol>
    </details>
  );
}
