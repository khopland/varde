import * as React from 'react';
import { Link, useRouterState } from '@tanstack/react-router';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Activity,
  Boxes,
  CalendarClock,
  GitBranch,
  KeyRound,
  Layers,
  ListTodo,
  Moon,
  Radio,
  RefreshCw,
  Search,
  Server,
  Stethoscope,
  Sun,
  Workflow,
} from 'lucide-react';
import { api, getAuthToken, IS_FIXTURES_MODE } from '@/api/client';
import { useAppContext } from '@/lib/app-context';
import { countProblems, useDiagnosis } from '@/lib/use-diagnosis';
import { useCapabilities } from '@/lib/use-capabilities';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { Input } from '@/components/ui/input';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { CommandPalette } from './CommandPalette';
import { TaskDetailDrawer } from './TaskDetailDrawer';

interface NavItem {
  to: string;
  label: string;
  icon: React.ComponentType<{ className?: string }>;
  badge?: number;
  badgeTone?: 'failed' | 'neutral';
  visible?: boolean;
}

export function AppShell({ children }: { children: React.ReactNode }) {
  const { theme, setTheme, refreshMs, setRefreshMs, hasToken, saveToken, setCommandOpen } = useAppContext();
  const pathname = useRouterState({ select: (s) => s.location.pathname });
  const queryClient = useQueryClient();

  const [authOpen, setAuthOpen] = React.useState(false);
  const [tokenInput, setTokenInput] = React.useState('');

  const { data: capabilities } = useCapabilities();

  const { data: diagnosis } = useDiagnosis();
  const problems = countProblems(diagnosis);

  const { data: overview, isFetching } = useQuery({
    queryKey: ['overview'],
    queryFn: api.overview,
    refetchInterval: refreshMs > 0 ? refreshMs : false,
  });

  const navItems: NavItem[] = [
    { to: '/', label: 'Overview', icon: Activity, visible: true },
    {
      to: '/diagnosis',
      label: 'Diagnosis',
      icon: Stethoscope,
      badge: problems > 0 ? problems : undefined,
      badgeTone: 'failed',
      visible: true,
    },
    {
      to: '/topics',
      label: 'Topics',
      icon: Layers,
      badge: overview?.topics.length,
      badgeTone: 'neutral',
      visible: true,
    },
    {
      to: '/tasks',
      label: 'Tasks',
      icon: ListTodo,
      badge: overview && overview.failed > 0 ? overview.failed : undefined,
      badgeTone: 'failed',
      visible: true,
    },
    { to: '/dags', label: 'Task lineage', icon: GitBranch, visible: true },
    { to: '/flows', label: 'Flows', icon: Workflow, visible: capabilities?.flows ?? false },
    { to: '/feeds', label: 'Feeds', icon: Radio, visible: capabilities?.feeds ?? false },
    { to: '/schedules', label: 'Schedules', icon: CalendarClock, visible: capabilities?.schedules ?? false },
    { to: '/batches', label: 'Batches', icon: Boxes, visible: true },
    {
      to: '/cluster',
      label: 'Cluster',
      icon: Server,
      badge: overview?.liveNodes,
      badgeTone: 'neutral',
      visible: true,
    },
  ];

  const handleOpenAuth = () => {
    setTokenInput(getAuthToken());
    setAuthOpen(true);
  };

  const handleSaveAuth = (e: React.FormEvent) => {
    e.preventDefault();
    saveToken(tokenInput);
    setAuthOpen(false);
    void queryClient.invalidateQueries();
  };

  return (
    <div className="flex min-h-screen bg-background text-foreground">
      <aside className="sticky top-0 flex h-screen w-56 shrink-0 flex-col border-r border-sidebar-border bg-sidebar">
        <div className="flex h-13 items-center gap-2.5 border-b border-sidebar-border px-4">
          <svg
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            strokeWidth="2.2"
            strokeLinecap="round"
            strokeLinejoin="round"
            className="h-5 w-5 text-primary"
          >
            <path d="M12 2 4 20h16L12 2Z" />
            <path d="M8.5 14h7" />
          </svg>
          <span className="text-sm font-semibold tracking-tight">Varde</span>
          {IS_FIXTURES_MODE && (
            <Badge variant="retry" className="ml-auto px-1.5 py-0 text-[10px]">
              DEMO
            </Badge>
          )}
        </div>

        <nav className="flex-1 space-y-0.5 overflow-y-auto p-2.5">
          {navItems
            .filter((item) => item.visible)
            .map((item) => {
              const Icon = item.icon;
              const active = item.to === '/' ? pathname === '/' : pathname.startsWith(item.to);
              return (
                <Link
                  key={item.to}
                  to={item.to}
                  className={cn(
                    'flex items-center justify-between rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors',
                    active
                      ? 'bg-accent text-accent-foreground'
                      : 'text-sidebar-foreground/75 hover:bg-accent/60 hover:text-sidebar-foreground',
                  )}
                >
                  <span className="flex items-center gap-2.5">
                    <Icon className={cn('h-4 w-4', active ? 'text-primary' : 'text-muted-foreground')} />
                    {item.label}
                  </span>
                  {item.badge !== undefined && (
                    <span
                      className={cn(
                        'rounded px-1.5 py-0.5 font-mono text-[10px] tabular-nums',
                        item.badgeTone === 'failed'
                          ? 'bg-red-500/15 text-red-600 dark:text-red-400'
                          : 'bg-muted text-muted-foreground',
                      )}
                    >
                      {item.badge}
                    </span>
                  )}
                </Link>
              );
            })}
        </nav>

        <div className="border-t border-sidebar-border p-3 text-[11px] text-muted-foreground">
          <div className="flex items-center justify-between">
            <span className="flex items-center gap-1.5">
              <span
                className={cn(
                  'h-2 w-2 rounded-full',
                  (overview?.liveNodes ?? 0) > 0 ? 'bg-emerald-500' : 'bg-amber-500',
                )}
              />
              {overview?.liveNodes ?? 0} live {overview?.liveNodes === 1 ? 'node' : 'nodes'}
            </span>
            {capabilities && !capabilities.canMutate && (
              <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                Read-only
              </Badge>
            )}
          </div>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-13 items-center justify-between gap-3 border-b border-border bg-background/90 px-5 backdrop-blur">
          <button
            type="button"
            onClick={() => setCommandOpen(true)}
            className="flex h-8 w-72 items-center justify-between rounded-md border border-border bg-card px-2.5 text-xs text-muted-foreground transition-colors hover:border-primary/40 hover:text-foreground cursor-pointer"
          >
            <span className="flex items-center gap-2">
              <Search className="h-3.5 w-3.5" />
              Search topics, views, or #task-id...
            </span>
            <kbd className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px]">⌘K</kbd>
          </button>

          <div className="flex items-center gap-2">
            <select
              aria-label="Auto-refresh interval"
              value={String(refreshMs)}
              onChange={(e) => setRefreshMs(Number(e.target.value))}
              className="h-8 rounded-md border border-border bg-card px-2 text-xs text-foreground outline-none focus:ring-2 focus:ring-ring cursor-pointer"
            >
              <option value="2000">Live: 2s</option>
              <option value="3000">Live: 3s</option>
              <option value="5000">Live: 5s</option>
              <option value="15000">Live: 15s</option>
              <option value="0">Paused</option>
            </select>

            <Button
              type="button"
              variant="outline"
              size="icon"
              onClick={() => void queryClient.invalidateQueries()}
              title="Refresh now"
            >
              <RefreshCw className={cn('h-3.5 w-3.5', isFetching && 'animate-spin')} />
            </Button>

            <Button
              type="button"
              variant={hasToken ? 'secondary' : 'outline'}
              size="sm"
              onClick={handleOpenAuth}
              title="Configure Bearer token"
            >
              <KeyRound className="h-3.5 w-3.5" />
              {hasToken ? 'Token set' : 'Auth'}
            </Button>

            <Button
              type="button"
              variant="outline"
              size="icon"
              onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
              title="Toggle theme"
            >
              {theme === 'dark' ? <Sun className="h-3.5 w-3.5" /> : <Moon className="h-3.5 w-3.5" />}
            </Button>
          </div>
        </header>

        <main className="flex-1 p-5">{children}</main>
      </div>

      <CommandPalette />
      <TaskDetailDrawer />

      <Dialog open={authOpen} onOpenChange={setAuthOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Bearer token</DialogTitle>
            <DialogDescription>
              Stored in sessionStorage for this browser tab and sent as Authorization: Bearer on API requests.
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSaveAuth} className="space-y-3">
            <Input
              type="password"
              placeholder="Paste bearer token (leave blank to clear)"
              value={tokenInput}
              onChange={(e) => setTokenInput(e.target.value)}
              autoFocus
            />
            <DialogFooter>
              <Button type="button" variant="outline" onClick={() => setAuthOpen(false)}>
                Cancel
              </Button>
              <Button type="submit">Save token</Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
