import * as React from 'react';
import { Command } from 'cmdk';
import { useNavigate } from '@tanstack/react-router';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  Boxes,
  CalendarClock,
  GitBranch,
  KeyRound,
  Layers,
  ListTodo,
  Radio,
  Search,
  Server,
  Stethoscope,
  Workflow,
} from 'lucide-react';
import { api } from '@/api/client';
import { useCapabilities } from '@/lib/use-capabilities';
import { useAppContext } from '@/lib/app-context';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';

export function CommandPalette() {
  const { commandOpen, setCommandOpen, setSelectedTaskId } = useAppContext();
  const navigate = useNavigate();
  const [search, setSearch] = React.useState('');

  const { data: overview } = useQuery({
    queryKey: ['overview'],
    queryFn: api.overview,
    enabled: commandOpen,
  });

  const { data: capabilities } = useCapabilities();

  const numericId = /^\d+$/.test(search.trim()) ? Number(search.trim()) : null;

  const go = (to: string, searchParams?: Record<string, string>) => {
    setCommandOpen(false);
    setSearch('');
    void navigate({ to, search: searchParams as never });
  };

  return (
    <Dialog open={commandOpen} onOpenChange={setCommandOpen}>
      <DialogContent className="max-w-xl overflow-hidden p-0">
        <DialogTitle className="sr-only">Command palette</DialogTitle>
        <Command className="flex flex-col bg-card text-card-foreground">
          <div className="flex items-center border-b border-border px-3">
            <Search className="mr-2 h-4 w-4 shrink-0 text-muted-foreground" />
            <Command.Input
              value={search}
              onValueChange={setSearch}
              placeholder="Jump to page, topic, or enter a task ID..."
              className="flex h-11 w-full bg-transparent text-sm outline-none placeholder:text-muted-foreground"
            />
          </div>
          <Command.List className="max-h-80 overflow-y-auto p-2 text-xs">
            <Command.Empty className="py-6 text-center text-muted-foreground">No matching items.</Command.Empty>

            {numericId != null && (
              <Command.Group heading="Direct lookup" className="mb-2">
                <Command.Item
                  onSelect={() => {
                    setCommandOpen(false);
                    setSearch('');
                    setSelectedTaskId(numericId);
                  }}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
                >
                  <KeyRound className="h-3.5 w-3.5 text-primary" />
                  <span>Inspect task #{numericId}</span>
                </Command.Item>
                <Command.Item
                  onSelect={() => go('/dags', { taskId: String(numericId) })}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
                >
                  <GitBranch className="h-3.5 w-3.5 text-primary" />
                  <span>Open lineage DAG for task #{numericId}</span>
                </Command.Item>
              </Command.Group>
            )}

            <Command.Group heading="Views" className="mb-2">
              <Command.Item
                onSelect={() => go('/')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <Activity className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Overview</span>
              </Command.Item>
              <Command.Item
                onSelect={() => go('/diagnosis')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <Stethoscope className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Diagnosis: what is wrong</span>
              </Command.Item>
              <Command.Item
                onSelect={() => go('/topics')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <Layers className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Topics &amp; rate limits</span>
              </Command.Item>
              <Command.Item
                onSelect={() => go('/tasks')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <ListTodo className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Tasks</span>
              </Command.Item>
              <Command.Item
                onSelect={() => go('/dags')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <GitBranch className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Task lineage</span>
              </Command.Item>
              {capabilities?.flows && (
                <Command.Item
                  onSelect={() => go('/flows')}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
                >
                  <Workflow className="h-3.5 w-3.5 text-muted-foreground" />
                  <span>Flows</span>
                </Command.Item>
              )}
              {capabilities?.feeds && (
                <Command.Item
                  onSelect={() => go('/feeds')}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
                >
                  <Radio className="h-3.5 w-3.5 text-muted-foreground" />
                  <span>Feeds</span>
                </Command.Item>
              )}
              {capabilities?.schedules && (
                <Command.Item
                  onSelect={() => go('/schedules')}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
                >
                  <CalendarClock className="h-3.5 w-3.5 text-muted-foreground" />
                  <span>Schedules</span>
                </Command.Item>
              )}
              <Command.Item
                onSelect={() => go('/batches')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <Boxes className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Batches</span>
              </Command.Item>
              <Command.Item
                onSelect={() => go('/cluster')}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-accent"
              >
                <Server className="h-3.5 w-3.5 text-muted-foreground" />
                <span>Cluster &amp; indexes</span>
              </Command.Item>
            </Command.Group>

            {overview && overview.topics.length > 0 && (
              <Command.Group heading="Topics">
                {overview.topics.map((t) => (
                  <Command.Item
                    key={t.topic}
                    value={`topic ${t.topic}`}
                    onSelect={() => go('/tasks', { topic: t.topic })}
                    className="flex cursor-pointer items-center justify-between rounded-md px-2.5 py-1.5 aria-selected:bg-accent"
                  >
                    <span className="font-mono">{t.topic}</span>
                    <span className="text-[11px] text-muted-foreground tabular-nums">
                      {t.ready} ready / {t.failed} failed
                    </span>
                  </Command.Item>
                ))}
              </Command.Group>
            )}
          </Command.List>
        </Command>
      </DialogContent>
    </Dialog>
  );
}
