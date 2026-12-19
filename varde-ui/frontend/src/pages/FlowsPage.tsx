import * as React from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { AlertTriangle, ArrowUpLeft, Search, Workflow } from 'lucide-react';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { FlowAction } from '@/api/types';
import { useAppContext } from '@/lib/app-context';
import { availableActions } from '@/lib/flow-actions';
import { useCapabilities } from '@/lib/use-capabilities';
import { formatDurationMs } from '@/lib/utils';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { JsonCodeBlock } from '@/components/varde/JsonCodeBlock';
import { StatusBadge } from '@/components/varde/StatusBadge';
import { ACTION_META, runDurationMs } from './flows/flow-model';
import { FlowRunList } from './flows/FlowRunList';
import { FlowRunTabs } from './flows/FlowRunTabs';
import { FlowSummary } from './flows/FlowSummary';

export function FlowsPage() {
  const { refreshMs, setSelectedTaskId } = useAppContext();
  const queryClient = useQueryClient();

  const [workflowFilter, setWorkflowFilter] = React.useState('');
  const [stateFilter, setStateFilter] = React.useState('');
  const [businessKeyInput, setBusinessKeyInput] = React.useState('');
  const [selectedRunId, setSelectedRunId] = React.useState<string | null>(null);

  const [confirmAction, setConfirmAction] = React.useState<FlowAction | null>(null);
  const [actionReason, setActionReason] = React.useState('');

  const { data: capabilities } = useCapabilities();

  const { data: workflowCounts = [] } = useQuery({
    queryKey: ['flow-counts'],
    queryFn: api.flowCounts,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const { data: runs = [], isLoading } = useQuery({
    queryKey: ['flows', workflowFilter, stateFilter, businessKeyInput.trim()],
    queryFn: () =>
      api.flows({
        flowName: workflowFilter || undefined,
        state: stateFilter || undefined,
        businessKey: businessKeyInput.trim() || undefined,
        limit: 100,
      }),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  React.useEffect(() => {
    if (!selectedRunId && runs.length > 0) {
      setSelectedRunId(runs[0].runId);
    }
  }, [selectedRunId, runs]);

  const { data: detail } = useQuery({
    queryKey: ['flow-detail', selectedRunId],
    queryFn: () => api.flowDetail(selectedRunId!),
    enabled: Boolean(selectedRunId),
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const actionMutation = useMutation({
    mutationFn: ({ runId, action, reason }: { runId: string; action: FlowAction; reason?: string }) =>
      api.flowAction(runId, action, reason),
    onSuccess: (res, vars) => {
      setConfirmAction(null);
      setActionReason('');
      if (res.updated) toast.success(`${ACTION_META[vars.action].label} applied to run.`);
      else toast.warning(`${ACTION_META[vars.action].label} had no effect (run state may have changed).`);
      void queryClient.invalidateQueries({ queryKey: ['flows'] });
      void queryClient.invalidateQueries({ queryKey: ['flow-counts'] });
      void queryClient.invalidateQueries({ queryKey: ['flow-detail', vars.runId] });
    },
    onError: (err) => {
      setConfirmAction(null);
      toast.error(err instanceof Error ? err.message : 'Action failed');
    },
  });

  const canRunFlowActions = Boolean(capabilities?.canMutate && capabilities?.flowAdmin);
  const runActions = detail ? availableActions(detail.run.state) : [];
  const hasFilters = Boolean(workflowFilter || stateFilter || businessKeyInput.trim());

  const triggerAction = (action: FlowAction) => {
    if (!detail) return;
    if (ACTION_META[action].needsReason) {
      setActionReason('');
      setConfirmAction(action);
    } else {
      actionMutation.mutate({ runId: detail.run.runId, action });
    }
  };

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">Flows</h1>
          <p className="text-xs text-muted-foreground">
            Durable workflow runs, parallel branches, child runs, saga compensations, and admin controls.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <div className="relative">
            <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
            <Input
              aria-label="Filter by business key"
              placeholder="Business key..."
              value={businessKeyInput}
              onChange={(e) => setBusinessKeyInput(e.target.value)}
              className="h-8 w-44 pl-8 text-xs"
            />
          </div>
          {workflowCounts.length > 0 && (
            <select
              aria-label="Filter workflow name"
              value={workflowFilter}
              onChange={(e) => setWorkflowFilter(e.target.value)}
              className="h-8 rounded-md border border-border bg-card px-2.5 text-xs outline-none focus:ring-2 focus:ring-ring"
            >
              <option value="">All workflows</option>
              {workflowCounts.map((wf) => (
                <option key={wf.workflow} value={wf.workflow}>
                  {wf.workflow}
                </option>
              ))}
            </select>
          )}
          <select
            aria-label="Filter flow state"
            value={stateFilter}
            onChange={(e) => setStateFilter(e.target.value)}
            className="h-8 rounded-md border border-border bg-card px-2.5 text-xs outline-none focus:ring-2 focus:ring-ring"
          >
            <option value="">All states</option>
            <option value="RUNNING">Running</option>
            <option value="WAITING">Waiting</option>
            <option value="COMPENSATING">Compensating</option>
            <option value="COMPLETED">Completed</option>
            <option value="FAILED">Failed</option>
            <option value="STUCK">Stuck</option>
            <option value="COMPENSATION_FAILED">Compensation failed</option>
            <option value="CANCELLED">Cancelled</option>
            <option value="TERMINATED">Terminated</option>
          </select>
          {hasFilters && (
            <Button
              variant="ghost"
              size="sm"
              className="h-8 text-xs"
              onClick={() => {
                setWorkflowFilter('');
                setStateFilter('');
                setBusinessKeyInput('');
              }}
            >
              Clear
            </Button>
          )}
        </div>
      </div>

      {workflowCounts.length > 0 && (
        <FlowSummary
          workflowCounts={workflowCounts}
          workflowFilter={workflowFilter}
          setWorkflowFilter={setWorkflowFilter}
          stateFilter={stateFilter}
          setStateFilter={setStateFilter}
        />
      )}

      <div className="grid gap-4 lg:grid-cols-12">
        <FlowRunList
          runs={runs}
          isLoading={isLoading}
          selectedRunId={selectedRunId}
          setSelectedRunId={setSelectedRunId}
        />

        <div className="space-y-4 lg:col-span-8">
          {!detail ? (
            <Card>
              <CardContent className="flex h-[540px] items-center justify-center text-xs text-muted-foreground">
                <span className="flex items-center gap-2">
                  <Workflow className="h-4 w-4" />
                  Select a workflow run to inspect.
                </span>
              </CardContent>
            </Card>
          ) : (
            <div className="space-y-3">
              <Card>
                <CardContent className="space-y-3 p-4">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0 space-y-1">
                      {detail.run.parentRunId && (
                        <Button
                          variant="ghost"
                          size="sm"
                          className="-ml-2 h-6 px-2 font-mono text-[11px] text-muted-foreground"
                          onClick={() => setSelectedRunId(detail.run.parentRunId!)}
                        >
                          <ArrowUpLeft className="mr-1 h-3 w-3" />
                          Parent run {detail.run.parentRunId.slice(0, 12)}
                        </Button>
                      )}
                      <div className="flex flex-wrap items-center gap-2">
                        <h2 className="font-mono text-sm font-semibold">
                          {detail.run.flowName}{' '}
                          <span className="text-muted-foreground">v{detail.run.flowVersion}</span>
                        </h2>
                        <StatusBadge state={detail.run.state} />
                        {(detail.run.generation ?? 0) > 0 && (
                          <Badge variant="outline" className="font-mono text-[10px]">
                            gen {detail.run.generation}
                          </Badge>
                        )}
                        {detail.run.businessKey && (
                          <Badge variant="secondary" className="font-mono text-[10px]">
                            key: {detail.run.businessKey}
                          </Badge>
                        )}
                      </div>
                      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px] text-muted-foreground">
                        <span>{detail.run.runId}</span>
                        <span>duration {formatDurationMs(runDurationMs(detail.run))}</span>
                        {(detail.run.failedActivations ?? 0) > 0 && (
                          <span className="text-red-500">
                            {detail.run.failedActivations} failed activation
                            {detail.run.failedActivations === 1 ? '' : 's'}
                          </span>
                        )}
                      </div>
                    </div>

                    {canRunFlowActions && runActions.length > 0 && (
                      <div className="flex flex-wrap items-center gap-1.5">
                        {runActions.map((action) => {
                          const meta = ACTION_META[action];
                          const Icon = meta.icon;
                          return (
                            <Button
                              key={action}
                              size="sm"
                              variant={meta.variant}
                              disabled={actionMutation.isPending}
                              onClick={() => triggerAction(action)}
                              className="h-7 gap-1 px-2.5 text-xs"
                            >
                              <Icon className="h-3 w-3" />
                              {meta.label}
                            </Button>
                          );
                        })}
                      </div>
                    )}
                  </div>


                  {detail.run.error && (
                    <div className="space-y-1 rounded-md border border-red-500/30 bg-red-500/5 p-3">
                      <div className="flex items-center gap-1.5 text-xs font-medium text-red-600 dark:text-red-400">
                        <AlertTriangle className="h-3.5 w-3.5" />
                        Run error
                      </div>
                      <JsonCodeBlock value={detail.run.error} maxHeight="max-h-32" />
                    </div>
                  )}
                </CardContent>
              </Card>

              <FlowRunTabs
                key={detail.run.runId}
                detail={detail}
                setSelectedRunId={setSelectedRunId}
                setSelectedTaskId={setSelectedTaskId}
              />
            </div>
          )}
        </div>
      </div>

      <Dialog open={confirmAction !== null} onOpenChange={(open) => !open && setConfirmAction(null)}>
        <DialogContent>
          {confirmAction && detail && (
            <>
              <DialogHeader>
                <DialogTitle>
                  {ACTION_META[confirmAction].label} workflow run?
                </DialogTitle>
                <DialogDescription>{ACTION_META[confirmAction].description}</DialogDescription>
              </DialogHeader>
              <div className="space-y-2">
                <div className="font-mono text-xs text-muted-foreground">
                  {detail.run.flowName} · {detail.run.runId}
                </div>
                <Input
                  aria-label="Reason (optional)"
                  placeholder="Optional reason for audit log..."
                  value={actionReason}
                  onChange={(e) => setActionReason(e.target.value)}
                />
              </div>
              <DialogFooter>
                <Button variant="ghost" onClick={() => setConfirmAction(null)}>
                  Keep running
                </Button>
                <Button
                  variant={ACTION_META[confirmAction].variant}
                  disabled={actionMutation.isPending}
                  onClick={() =>
                    actionMutation.mutate({
                      runId: detail.run.runId,
                      action: confirmAction,
                      reason: actionReason,
                    })
                  }
                >
                  Confirm {ACTION_META[confirmAction].label.toLowerCase()}
                </Button>
              </DialogFooter>
            </>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
}
