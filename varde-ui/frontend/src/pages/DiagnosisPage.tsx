import { useNavigate } from '@tanstack/react-router';
import { AlertTriangle, CheckCircle2, EyeOff, RefreshCw } from 'lucide-react';
import type { Finding } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { countProblems, NOT_CHECKED, useDiagnosis } from '@/lib/use-diagnosis';
import { cn, formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Card } from '@/components/ui/card';
import { DiagnosticDetails } from '@/components/DiagnosticCard';

const TITLES: Record<string, string> = {
  DATABASE: 'The database does not answer',
  NODE_DOWN: 'This node runs no tasks',
  NO_NODE: 'No node is running',
  POOL_TOO_SMALL: 'Too few database connections',
  CLEANUP_BLOCKED: 'An old transaction keeps Postgres from cleaning up',
  TOPIC_PAUSED: 'A paused topic has tasks waiting',
  NO_HANDLER: 'No node handles a topic',
  KEY_BLOCKED: 'A task blocks its key',
  GATE: 'A rate limit or circuit breaker holds back a topic',
  FAILING: 'Many tasks fail',
  BACKLOG: 'A topic falls behind',
  HEALTH_LIMIT: 'A health limit is exceeded',
  SETTINGS_DIFFER: 'Nodes have different settings',
  NO_NOTIFICATIONS: 'This node hears no notifications',
  NOT_CHECKED: 'Not everything could be checked',
};

export function DiagnosisPage() {
  const { data: diagnosis, error, isFetching, refetch } = useDiagnosis();
  const problems = countProblems(diagnosis);
  const unchecked = (diagnosis?.findings.length ?? 0) > problems;

  return (
    <div className="mx-auto max-w-4xl space-y-4">
      <div className="flex items-start justify-between gap-4">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Diagnosis</h1>
          <p className="text-xs text-muted-foreground">
            What is wrong with the queue now, and what to do about it. What holds back the most comes first.
          </p>
        </div>
        <Button variant="outline" size="sm" onClick={() => void refetch()} disabled={isFetching}>
          <RefreshCw className={cn('h-3.5 w-3.5', isFetching && 'animate-spin')} />
          Check again
        </Button>
      </div>

      {error && (
        <Card role="alert" className="border-red-500/40 p-4 text-sm">
          The dashboard's server did not answer: {error.message}
        </Card>
      )}

      {!diagnosis && !error && <Card className="p-8 text-center text-sm text-muted-foreground">Checking...</Card>}

      {diagnosis && problems === 0 && (
        <Card className="flex items-center gap-3 p-4">
          <CheckCircle2 className={cn('h-5 w-5 shrink-0', unchecked ? 'text-muted-foreground' : 'text-emerald-500')} />
          <div className="text-sm">
            <p className="font-medium">
              {unchecked ? 'Nothing wrong was found, but not everything could be checked' : 'Nothing is wrong'}
            </p>
            <p className="text-xs text-muted-foreground">
              No task has waited for a minute without a reason to, and nothing keeps Postgres from cleaning up.
            </p>
          </div>
        </Card>
      )}

      {diagnosis?.findings.map((finding, i) => <FindingCard key={`${finding.problem}-${i}`} finding={finding} />)}

      {diagnosis && (
        <p className="text-xs text-muted-foreground">
          Checked {formatRelativeTime(diagnosis.at)} by the node <span className="font-mono">{diagnosis.node}</span>. What is
          said about connections, notifications, rate limits and settings holds for that node. Others may differ, so open their
          dashboards too if this does not explain what you see. Feeds, schedules and flows have pages of their own.
        </p>
      )}
    </div>
  );
}

function FindingCard({ finding }: { finding: Finding }) {
  const { setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const unchecked = finding.problem === NOT_CHECKED;
  const Icon = unchecked ? EyeOff : AlertTriangle;
  const { topic, taskId } = finding;

  return (
    <Card className={cn('border-l-4 p-4', unchecked ? 'border-l-zinc-400' : 'border-l-amber-500')}>
      <div className="flex items-start gap-3">
        <Icon className={cn('mt-0.5 h-4 w-4 shrink-0', unchecked ? 'text-muted-foreground' : 'text-amber-500')} />
        <div className="min-w-0 flex-1 space-y-3">
          <div className="flex flex-wrap items-baseline justify-between gap-x-4">
            <h2 className="text-sm font-semibold">{TITLES[finding.problem] ?? finding.problem}</h2>
            {finding.since && (
              <span className="text-xs text-muted-foreground" title={formatTimestamp(finding.since)}>
                began {formatRelativeTime(finding.since)}
              </span>
            )}
          </div>
          {finding.diagnostic ? (
            <DiagnosticDetails diagnostic={finding.diagnostic} />
          ) : (
            <>
              <p className="text-sm wrap-anywhere">{finding.message}.</p>
              <div className="rounded-md bg-muted/60 p-3 text-sm">
                <p className="mb-0.5 text-xs font-medium text-muted-foreground">What to do</p>
                <p className="wrap-anywhere">{finding.advice}</p>
              </div>
            </>
          )}
          {(topic != null || taskId != null) && (
            <div className="flex flex-wrap gap-2">
              {taskId != null && (
                <Button variant="outline" size="sm" onClick={() => setSelectedTaskId(taskId)}>
                  Open task {taskId}
                </Button>
              )}
              {topic != null && (
                <>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => void navigate({ to: '/tasks', search: { topic } as never })}
                  >
                    See its tasks
                  </Button>
                  <Button variant="outline" size="sm" onClick={() => void navigate({ to: '/topics' })}>
                    Go to topics
                  </Button>
                </>
              )}
            </div>
          )}
        </div>
      </div>
    </Card>
  );
}
