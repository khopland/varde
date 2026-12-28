import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { FastForward, Pause, Play } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import { useCapabilities } from '@/lib/use-capabilities';
import { useAppContext } from '@/lib/app-context';
import { formatRelativeTime, formatTimestamp } from '@/lib/utils';
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card';
import { Button } from '@/components/ui/button';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { StatusBadge } from '@/components/varde/StatusBadge';

/** The server sends no more than this: `UiQueries.listSchedules`. */
const MAX_SCHEDULES = 500;

export function SchedulesPage() {
  const { refreshMs } = useAppContext();
  const queryClient = useQueryClient();

  const { data: capabilities } = useCapabilities();

  const { data: schedules = [], isLoading } = useQuery({
    queryKey: ['schedules'],
    queryFn: api.schedules,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const togglePause = useMutation({
    mutationFn: ({ name, paused }: { name: string; paused: boolean }) =>
      paused ? api.resumeSchedule(name) : api.pauseSchedule(name),
    onSuccess: (_res, vars) => {
      toast.success(vars.paused ? `Resumed schedule ${vars.name}` : `Paused schedule ${vars.name}`);
      void queryClient.invalidateQueries({ queryKey: ['schedules'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const runNow = useMutation({
    mutationFn: (name: string) => api.runScheduleNow(name),
    onSuccess: (res, name) => {
      if (res.fired) toast.success(`Ran schedule ${name}`);
      else toast.warning(`There is no schedule ${name} any more`);
      void queryClient.invalidateQueries({ queryKey: ['schedules'] });
    },
    onError: (err: Error) => toast.error(err.message),
  });

  const canMutate = capabilities?.canMutate ?? false;

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold tracking-tight">Schedules</h1>
        <p className="text-xs text-muted-foreground">
          Recurring cron schedules from varde-recurring, with next/last run times and linked task inspections.
        </p>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>
            Recurring schedules ({schedules.length < MAX_SCHEDULES ? schedules.length : `the first ${MAX_SCHEDULES} by name`})
          </CardTitle>
        </CardHeader>
        <CardContent className="p-0">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Topic</TableHead>
                <TableHead>Cron</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Next run</TableHead>
                <TableHead>Last run</TableHead>
                <TableHead className="text-right">Control</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isLoading ? (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    Loading schedules...
                  </TableCell>
                </TableRow>
              ) : schedules.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    No recurring schedules configured.
                  </TableCell>
                </TableRow>
              ) : (
                schedules.map((s) => (
                  <TableRow key={s.name}>
                    <TableCell className="font-mono font-medium">{s.name}</TableCell>
                    <TableCell className="font-mono text-muted-foreground">{s.topic}</TableCell>
                    <TableCell>
                      <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[11px]">{s.cron}</span>
                      <span className="ml-1.5 text-[11px] text-muted-foreground">{s.timezone}</span>
                    </TableCell>
                    <TableCell>
                      <StatusBadge state={s.paused ? 'PAUSED' : 'ACTIVE'} />
                    </TableCell>
                    <TableCell className="font-mono text-[11px]" title={formatTimestamp(s.nextRunAt)}>
                      {formatRelativeTime(s.nextRunAt)}
                    </TableCell>
                    <TableCell
                      className="font-mono text-[11px] text-muted-foreground"
                      title={formatTimestamp(s.lastRunAt)}
                    >
                      {formatRelativeTime(s.lastRunAt)}
                    </TableCell>
                    <TableCell className="whitespace-nowrap text-right">
                      <Button
                        variant="ghost"
                        size="sm"
                        title="Push its task now. The next run stays when it is"
                        disabled={!canMutate || runNow.isPending}
                        onClick={() => runNow.mutate(s.name)}
                      >
                        <FastForward className="h-3.5 w-3.5" />
                        Run now
                      </Button>
                      <Button
                        variant="ghost"
                        size="sm"
                        disabled={!canMutate || togglePause.isPending}
                        onClick={() => togglePause.mutate({ name: s.name, paused: s.paused })}
                      >
                        {s.paused ? <Play className="h-3.5 w-3.5" /> : <Pause className="h-3.5 w-3.5" />}
                        {s.paused ? 'Resume' : 'Pause'}
                      </Button>
                    </TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}
