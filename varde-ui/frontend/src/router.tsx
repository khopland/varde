import { createRootRoute, createRoute, createRouter, Outlet } from '@tanstack/react-router';
import { getBasePath } from '@/api/shared';
import { AppShell } from '@/components/varde/AppShell';
import { OverviewPage } from '@/pages/OverviewPage';
import { DiagnosisPage } from '@/pages/DiagnosisPage';
import { TopicsPage } from '@/pages/TopicsPage';
import { TasksPage } from '@/pages/TasksPage';
import { DagsPage } from '@/pages/DagsPage';
import { FlowsPage } from '@/pages/FlowsPage';
import { FeedsPage } from '@/pages/FeedsPage';
import { SchedulesPage } from '@/pages/SchedulesPage';
import { ClusterPage } from '@/pages/ClusterPage';
import { BatchesPage } from '@/pages/BatchesPage';

const rootRoute = createRootRoute({
  component: () => (
    <AppShell>
      <Outlet />
    </AppShell>
  ),
});

const overviewRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/',
  component: OverviewPage,
});

const diagnosisRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/diagnosis',
  component: DiagnosisPage,
});

const topicsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/topics',
  component: TopicsPage,
});

const tasksRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/tasks',
  component: TasksPage,
});

const dagsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/dags',
  component: DagsPage,
});

const flowsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/flows',
  component: FlowsPage,
});

const feedsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/feeds',
  component: FeedsPage,
});

const schedulesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/schedules',
  component: SchedulesPage,
});

const batchesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/batches',
  component: BatchesPage,
});

const clusterRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/cluster',
  component: ClusterPage,
});

const routeTree = rootRoute.addChildren([
  overviewRoute,
  diagnosisRoute,
  topicsRoute,
  tasksRoute,
  dagsRoute,
  flowsRoute,
  feedsRoute,
  schedulesRoute,
  batchesRoute,
  clusterRoute,
]);

export const router = createRouter({
  routeTree,
  basepath: getBasePath() || '/',
  defaultNotFoundComponent: OverviewPage,
});

declare module '@tanstack/react-router' {
  interface Register {
    router: typeof router;
  }
}
