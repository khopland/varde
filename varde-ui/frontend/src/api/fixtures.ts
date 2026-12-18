import type {
  AttemptSummary,
  BulkAction,
  BulkPreview,
  Capabilities,
  FeedDetail,
  FeedPeekPage,
  FeedSummary,
  FlowAction,
  FlowRunDetail,
  FlowRunSummary,
  FlowWorkflowCounts,
  IndexStats,
  NodeSummary,
  Overview,
  RateLimitEntry,
  ScheduleSummary,
  SnapshotPoint,
  TaskDetail,
  TaskState,
  TaskSummary,
} from './types';

const now = Date.now();
const iso = (offsetSec: number) => new Date(now + offsetSec * 1000).toISOString();

export const fixtureCapabilities: Capabilities = {
  flows: true,
  flowAdmin: true,
  feeds: true,
  feedAdmin: true,
  schedules: true,
  canMutate: true,
};

const fixtureTasksData: TaskDetail[] = [
  {
    id: 1001,
    topic: 'orders.ingest',
    state: 'DONE',
    attempt: 1,
    maxAttempts: 5,
    priority: 10,
    dedupKey: 'order-2026-88412',
    runAt: iso(-180),
    lockedBy: null,
    createdAt: iso(-185),
    updatedAt: iso(-174),
    parentId: null,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ orderId: 'ORD-88412', customerId: 'cust_901', totalNok: 14950, items: 4 }),
    headers: JSON.stringify({ traceId: 'tr-991a7c', source: 'checkout-api' }),
    checkpoints: { validated: 'true', fanoutCount: '3' },
  },
  {
    id: 1002,
    topic: 'payments.authorize',
    state: 'DONE',
    attempt: 1,
    maxAttempts: 5,
    priority: 10,
    dedupKey: 'pay-88412',
    runAt: iso(-173),
    lockedBy: null,
    createdAt: iso(-174),
    updatedAt: iso(-168),
    parentId: 1001,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ orderId: 'ORD-88412', amountNok: 14950, provider: 'vipps' }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
    checkpoints: { authRef: 'vp_772189' },
  },
  {
    id: 1003,
    topic: 'inventory.reserve',
    state: 'RUNNING',
    attempt: 2,
    maxAttempts: 5,
    priority: 5,
    dedupKey: 'inv-88412',
    runAt: iso(-15),
    lockedBy: 'varde-worker-eu-01',
    createdAt: iso(-174),
    updatedAt: iso(-3),
    parentId: 1001,
    rootId: 1001,
    lastError: 'Temporary lock timeout on warehouse_oslo_02',
    payload: JSON.stringify({ orderId: 'ORD-88412', warehouse: 'oslo-02', skus: ['SKU-11', 'SKU-24', 'SKU-90', 'SKU-99'] }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
    checkpoints: { reserved: 'SKU-11,SKU-24' },
  },
  {
    id: 1004,
    topic: 'shipping.quote',
    state: 'RETRY',
    attempt: 3,
    maxAttempts: 5,
    priority: 0,
    dedupKey: 'ship-88412',
    runAt: iso(42),
    lockedBy: null,
    createdAt: iso(-174),
    updatedAt: iso(-20),
    parentId: 1001,
    rootId: 1001,
    lastError: 'HTTP 503 from carrier-gateway.bring.no (timeout after 5000ms)',
    payload: JSON.stringify({ orderId: 'ORD-88412', postalCode: '0150', weightGrams: 2400 }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
    checkpoints: {},
  },
  {
    id: 1005,
    topic: 'invoices.pdf',
    state: 'FAILED',
    attempt: 5,
    maxAttempts: 5,
    priority: 0,
    dedupKey: 'inv-pdf-88390',
    runAt: iso(-600),
    lockedBy: null,
    createdAt: iso(-900),
    updatedAt: iso(-580),
    parentId: 1002,
    rootId: 1001,
    lastError: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
    payload: JSON.stringify({ orderId: 'ORD-88390', orgNumber: '999888777', locale: 'nb-NO' }),
    headers: JSON.stringify({ traceId: 'tr-782b1d' }),
    checkpoints: {},
  },
  {
    id: 1006,
    topic: 'notifications.email',
    state: 'READY',
    attempt: 0,
    maxAttempts: 3,
    priority: 0,
    dedupKey: 'mail-88412',
    runAt: iso(-4),
    lockedBy: null,
    createdAt: iso(-10),
    updatedAt: iso(-10),
    parentId: 1002,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ template: 'payment-receipt', to: 'ops@example.org', orderId: 'ORD-88412' }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
    checkpoints: {},
  },
  {
    id: 1007,
    topic: 'ledger.reconcile',
    state: 'FAILED',
    attempt: 4,
    maxAttempts: 4,
    priority: 15,
    dedupKey: 'reconcile-2026-04-20',
    runAt: iso(-1200),
    lockedBy: null,
    createdAt: iso(-1500),
    updatedAt: iso(-1150),
    parentId: null,
    rootId: 1007,
    lastError: 'Balance mismatch: expected 418920.00 NOK, actual 418915.50 NOK (delta -4.50)',
    payload: JSON.stringify({ date: '2026-04-20', currency: 'NOK', account: '1920-clearing' }),
    headers: JSON.stringify({ traceId: 'tr-510f0a' }),
    checkpoints: { lastBatch: '90' },
  },
  {
    id: 1008,
    topic: 'notifications.email',
    state: 'READY',
    attempt: 0,
    maxAttempts: 3,
    priority: 0,
    dedupKey: null,
    runAt: iso(-1),
    lockedBy: null,
    createdAt: iso(-5),
    updatedAt: iso(-5),
    parentId: null,
    rootId: 1008,
    lastError: null,
    payload: JSON.stringify({ template: 'daily-digest', to: 'team@example.org' }),
    headers: null,
    checkpoints: {},
  },
];

const fixtureAttempts: Record<number, AttemptSummary[]> = {
  1003: [
    {
      attempt: 1,
      nodeId: 'varde-worker-eu-02',
      startedAt: iso(-160),
      finishedAt: iso(-155),
      outcome: 'RETRY',
      error: 'Temporary lock timeout on warehouse_oslo_02',
    },
    {
      attempt: 2,
      nodeId: 'varde-worker-eu-01',
      startedAt: iso(-15),
      finishedAt: null,
      outcome: 'RUNNING',
      error: null,
    },
  ],
  1005: [
    {
      attempt: 1,
      nodeId: 'varde-worker-eu-01',
      startedAt: iso(-890),
      finishedAt: iso(-889),
      outcome: 'RETRY',
      error: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
    },
    {
      attempt: 5,
      nodeId: 'varde-worker-eu-02',
      startedAt: iso(-581),
      finishedAt: iso(-580),
      outcome: 'FAILED',
      error: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
    },
  ],
};

const fixtureRateLimits: RateLimitEntry[] = [
  { topic: 'shipping.quote', ratePerSec: 25, burst: 50, tokens: 18.4, refilledAt: iso(-1) },
  { topic: 'notifications.email', ratePerSec: 100, burst: 250, tokens: 248.0, refilledAt: iso(-1) },
];

const fixtureFlows: FlowRunDetail[] = [
  {
    run: {
      runId: 'flw_01JRX8K2M9A4P0',
      flowName: 'order-fulfillment',
      flowVersion: 3,
      state: 'WAITING',
      inputJson: JSON.stringify({ orderId: 'ORD-88412', customerId: 'cust_901', amountNok: 14950 }),
      outputJson: null,
      error: null,
      wakeAt: iso(1800),
      waitingSignal: 'warehouse.packed',
      parentRunId: null,
      rootRunId: 'flw_01JRX8K2M9A4P0',
      createdAt: iso(-185),
      updatedAt: iso(-15),
      completedAt: null,
    },
    events: [
      { generation: 0, branchPath: '', seq: 1, kind: 'FLOW_STARTED', status: 'OK', stepName: null, payloadJson: JSON.stringify({ orderId: 'ORD-88412' }), taskId: null, childRunId: null, createdAt: iso(-185) },
      { generation: 0, branchPath: '', seq: 2, kind: 'STEP_COMPLETED', status: 'OK', stepName: 'validate-order', payloadJson: JSON.stringify({ ok: true }), taskId: 1001, childRunId: null, createdAt: iso(-178) },
      { generation: 0, branchPath: '', seq: 3, kind: 'STEP_COMPLETED', status: 'OK', stepName: 'authorize-payment', payloadJson: JSON.stringify({ authRef: 'vp_772189' }), taskId: 1002, childRunId: null, createdAt: iso(-168) },
      { generation: 0, branchPath: 'b0', seq: 4, kind: 'CHILD_FLOW_STARTED', status: 'OK', stepName: 'reserve-inventory', payloadJson: null, taskId: null, childRunId: 'flw_01JRX8K9B2C1D0', createdAt: iso(-167) },
      { generation: 0, branchPath: 'b1', seq: 4, kind: 'STEP_STARTED', status: 'OK', stepName: 'request-shipping-quote', payloadJson: null, taskId: 1004, childRunId: null, createdAt: iso(-165) },
      { generation: 0, branchPath: '', seq: 5, kind: 'WAIT_SIGNAL', status: 'OK', stepName: 'await-warehouse-pack', payloadJson: JSON.stringify({ signal: 'warehouse.packed' }), taskId: null, childRunId: null, createdAt: iso(-15) },
    ],
    state: {
      paymentRef: '"vp_772189"',
      warehouse: '"oslo-02"',
      shippingCarrier: '"bring-parcel"',
    },
    signals: [
      { id: 11, name: 'fraud.approved', payloadJson: JSON.stringify({ score: 0.02 }), receivedAt: iso(-170), consumedAt: iso(-169) },
    ],
    children: [
      {
        runId: 'flw_01JRX8K9B2C1D0',
        flowName: 'inventory-reservation',
        flowVersion: 1,
        state: 'RUNNING',
        inputJson: JSON.stringify({ warehouse: 'oslo-02', items: 4 }),
        outputJson: null,
        error: null,
        wakeAt: null,
        waitingSignal: null,
        parentRunId: 'flw_01JRX8K2M9A4P0',
        rootRunId: 'flw_01JRX8K2M9A4P0',
        createdAt: iso(-167),
        updatedAt: iso(-4),
        completedAt: null,
      },
    ],
  },
  {
    run: {
      runId: 'flw_01JRX7F1Q8Z2E9',
      flowName: 'monthly-settlement',
      flowVersion: 2,
      state: 'COMPLETED',
      inputJson: JSON.stringify({ period: '2026-03' }),
      outputJson: JSON.stringify({ settledCount: 412, totalNok: 2890120 }),
      error: null,
      wakeAt: null,
      waitingSignal: null,
      parentRunId: null,
      rootRunId: 'flw_01JRX7F1Q8Z2E9',
      createdAt: iso(-4200),
      updatedAt: iso(-3910),
      completedAt: iso(-3910),
    },
    events: [
      { generation: 0, branchPath: '', seq: 1, kind: 'FLOW_STARTED', status: 'OK', stepName: null, payloadJson: null, taskId: null, childRunId: null, createdAt: iso(-4200) },
      { generation: 0, branchPath: '', seq: 2, kind: 'STEP_COMPLETED', status: 'OK', stepName: 'fetch-ledger', payloadJson: null, taskId: null, childRunId: null, createdAt: iso(-4100) },
      { generation: 0, branchPath: '', seq: 3, kind: 'STEP_COMPLETED', status: 'OK', stepName: 'generate-payouts', payloadJson: null, taskId: null, childRunId: null, createdAt: iso(-3980) },
      { generation: 0, branchPath: '', seq: 4, kind: 'FLOW_COMPLETED', status: 'OK', stepName: null, payloadJson: JSON.stringify({ settledCount: 412 }), taskId: null, childRunId: null, createdAt: iso(-3910) },
    ],
    state: { settledCount: '412' },
    signals: [],
    children: [],
  },
];

const fixtureFeeds: Record<string, FeedDetail> = {
  'customer-events': {
    name: 'customer-events',
    paused: false,
    partitions: [
      {
        feedName: 'customer-events',
        partitionKey: 'p-0',
        cursor: 'seq:9841205',
        paused: false,
        ownerNode: 'varde-worker-eu-01',
        leaseUntil: iso(28),
        leaseActive: true,
        consecutiveErrors: 0,
        lastError: null,
        nextPollAt: iso(2),
        itemsProcessed: 482910,
        updatedAt: iso(-1),
      },
      {
        feedName: 'customer-events',
        partitionKey: 'p-1',
        cursor: 'seq:9840998',
        paused: false,
        ownerNode: 'varde-worker-eu-02',
        leaseUntil: iso(24),
        leaseActive: true,
        consecutiveErrors: 2,
        lastError: 'Upstream HTTP 429 Too Many Requests (Retry-After: 5s)',
        nextPollAt: iso(5),
        itemsProcessed: 481204,
        updatedAt: iso(-6),
      },
    ],
    replays: [
      {
        id: 'replay-0007',
        feedName: 'customer-events',
        partitionKey: 'p-0',
        fromCursor: 'seq:9800000',
        toCursor: 'seq:9810000',
        state: 'DONE',
        itemsReplayed: 10000,
        error: null,
        createdAt: iso(-7200),
        completedAt: iso(-7110),
      },
    ],
    history: [
      { id: 101, feedName: 'customer-events', partitionKey: 'p-0', cursor: 'seq:9841205', itemsCount: 142, recordedAt: iso(-5) },
      { id: 100, feedName: 'customer-events', partitionKey: 'p-1', cursor: 'seq:9840998', itemsCount: 98, recordedAt: iso(-12) },
      { id: 99, feedName: 'customer-events', partitionKey: 'p-0', cursor: 'seq:9841063', itemsCount: 155, recordedAt: iso(-65) },
    ],
  },
  'billing-updates': {
    name: 'billing-updates',
    paused: true,
    partitions: [
      {
        feedName: 'billing-updates',
        partitionKey: 'default',
        cursor: '2026-04-20T09:15:00Z#441',
        paused: true,
        ownerNode: null,
        leaseUntil: iso(-300),
        leaseActive: false,
        consecutiveErrors: 0,
        lastError: null,
        nextPollAt: null,
        itemsProcessed: 12980,
        updatedAt: iso(-310),
      },
    ],
    replays: [],
    history: [
      { id: 88, feedName: 'billing-updates', partitionKey: 'default', cursor: '2026-04-20T09:15:00Z#441', itemsCount: 24, recordedAt: iso(-310) },
    ],
  },
};

const fixtureSchedules: ScheduleSummary[] = [
  {
    name: 'nightly-ledger-reconcile',
    topic: 'ledger.reconcile',
    cron: '0 2 * * *',
    timezone: 'Europe/Oslo',
    payload: JSON.stringify({ currency: 'NOK' }),
    paused: false,
    nextRunAt: iso(28800),
    lastRunAt: iso(-57600),
    lastTaskId: 1007,
    createdAt: iso(-864000),
    updatedAt: iso(-57600),
  },
  {
    name: 'hourly-digest-mail',
    topic: 'notifications.email',
    cron: '0 * * * *',
    timezone: 'UTC',
    payload: JSON.stringify({ template: 'hourly-digest' }),
    paused: false,
    nextRunAt: iso(1920),
    lastRunAt: iso(-1680),
    lastTaskId: 1008,
    createdAt: iso(-432000),
    updatedAt: iso(-1680),
  },
  {
    name: 'weekly-archive-prune',
    topic: 'maintenance.prune',
    cron: '30 4 * * 0',
    timezone: 'UTC',
    payload: JSON.stringify({ retentionDays: 30 }),
    paused: true,
    nextRunAt: iso(259200),
    lastRunAt: iso(-345600),
    lastTaskId: null,
    createdAt: iso(-1200000),
    updatedAt: iso(-345600),
  },
];

const fixtureNodes: NodeSummary[] = [
  { nodeId: 'varde-worker-eu-01', lastSeenAt: iso(-2), startedAt: iso(-86400), maxInflight: 32, inflight: 11, live: true },
  { nodeId: 'varde-worker-eu-02', lastSeenAt: iso(-3), startedAt: iso(-86300), maxInflight: 32, inflight: 9, live: true },
  { nodeId: 'varde-worker-eu-03', lastSeenAt: iso(-420), startedAt: iso(-172800), maxInflight: 32, inflight: 0, live: false },
];

const fixtureIndexStats: IndexStats[] = [
  { indexName: 'varde_run_queue_idx', tableName: 'varde.task', indexBytes: 18_432_000, tableBytes: 142_000_000, valid: true },
  { indexName: 'varde_task_dedup_idx', tableName: 'varde.task', indexBytes: 24_576_000, tableBytes: 142_000_000, valid: true },
  { indexName: 'varde_task_root_idx', tableName: 'varde.task', indexBytes: 9_216_000, tableBytes: 142_000_000, valid: true },
];

const fixtureSnapshots: SnapshotPoint[] = Array.from({ length: 24 }, (_, i) => {
  const offset = -(23 - i) * 150;
  return {
    capturedAt: iso(offset),
    topic: 'orders.ingest',
    ready: Math.max(0, Math.round(12 + Math.sin(i / 2.5) * 9)),
    running: Math.max(1, Math.round(8 + Math.cos(i / 3) * 4)),
    retry: i % 5 === 0 ? 3 : 1,
    failed: i > 18 ? 2 : 1,
    done: 1200 + i * 38,
    oldestReadyAgeMs: Math.round(450 + Math.abs(Math.sin(i / 2)) * 2100),
  };
});

const pausedTopics = new Set<string>(['invoices.pdf']);

export function getFixtureOverview(): Overview {
  const byTopic = new Map<string, { ready: number; running: number; retry: number; suspended: number; failed: number; done: number; canceled: number; oldestReadyAt: string | null }>();
  for (const t of fixtureTasksData) {
    const cur = byTopic.get(t.topic) ?? { ready: 0, running: 0, retry: 0, suspended: 0, failed: 0, done: 0, canceled: 0, oldestReadyAt: null };
    if (t.state === 'READY') {
      cur.ready++;
      if (!cur.oldestReadyAt || t.runAt < cur.oldestReadyAt) cur.oldestReadyAt = t.runAt;
    } else if (t.state === 'RUNNING') cur.running++;
    else if (t.state === 'RETRY') cur.retry++;
    else if (t.state === 'SUSPENDED') cur.suspended++;
    else if (t.state === 'FAILED') cur.failed++;
    else if (t.state === 'DONE') cur.done++;
    else if (t.state === 'CANCELED') cur.canceled++;
    byTopic.set(t.topic, cur);
  }
  const topics = Array.from(byTopic.entries()).map(([topic, c]) => ({
    topic,
    ...c,
    paused: pausedTopics.has(topic),
  }));
  return {
    ready: topics.reduce((a, b) => a + b.ready, 0),
    running: topics.reduce((a, b) => a + b.running, 0),
    retry: topics.reduce((a, b) => a + b.retry, 0),
    suspended: topics.reduce((a, b) => a + b.suspended, 0),
    failed: topics.reduce((a, b) => a + b.failed, 0),
    done: topics.reduce((a, b) => a + b.done, 0),
    canceled: topics.reduce((a, b) => a + b.canceled, 0),
    liveNodes: fixtureNodes.filter((n) => n.live).length,
    pausedTopics: pausedTopics.size,
    topics,
  };
}

export function getFixtureTasks(params: { topic?: string; state?: string; dedupKey?: string }): TaskSummary[] {
  return fixtureTasksData.filter((t) => {
    if (params.topic && t.topic !== params.topic) return false;
    if (params.state && t.state !== params.state) return false;
    if (params.dedupKey && t.dedupKey !== params.dedupKey) return false;
    return true;
  });
}

export function getFixtureTaskDetail(id: number): TaskDetail | null {
  return fixtureTasksData.find((t) => t.id === id) ?? null;
}

export function getFixtureAttempts(id: number): AttemptSummary[] {
  return fixtureAttempts[id] ?? [];
}

export function getFixtureTree(id: number): TaskSummary[] {
  const target = fixtureTasksData.find((t) => t.id === id);
  if (!target) return [];
  const root = target.rootId ?? target.id;
  return fixtureTasksData.filter((t) => (t.rootId ?? t.id) === root);
}

export function getFixtureNodes(): NodeSummary[] {
  return fixtureNodes;
}

export function getFixtureSnapshots(): SnapshotPoint[] {
  return fixtureSnapshots;
}

export function getFixtureIndexStats(): IndexStats[] {
  return fixtureIndexStats;
}

export function getFixtureRateLimits(): RateLimitEntry[] {
  return fixtureRateLimits;
}

export function getFixtureFlowCounts(): FlowWorkflowCounts[] {
  const byWf = new Map<string, Record<string, number>>();
  for (const f of fixtureFlows) {
    const counts = byWf.get(f.run.flowName) ?? {};
    counts[f.run.state] = (counts[f.run.state] ?? 0) + 1;
    byWf.set(f.run.flowName, counts);
  }
  return Array.from(byWf.entries()).map(([workflow, counts]) => ({ workflow, counts }));
}

export function getFixtureFlowRuns(params: {
  flowName?: string;
  state?: string;
  businessKey?: string;
}): FlowRunSummary[] {
  return fixtureFlows
    .map((f) => f.run)
    .filter((r) => {
      if (params.flowName && r.flowName !== params.flowName) return false;
      if (params.state && r.state !== params.state) return false;
      if (params.businessKey && !(r.businessKey ?? '').toLowerCase().includes(params.businessKey.toLowerCase())) {
        return false;
      }
      return true;
    });
}

export function getFixtureFlowDetail(runId: string): FlowRunDetail | null {
  return fixtureFlows.find((f) => f.run.runId === runId) ?? null;
}

export function mutateFixtureFlowAction(runId: string, action: FlowAction, reason?: string): boolean {
  const target = fixtureFlows.find((f) => f.run.runId === runId);
  if (!target) return false;
  if (action === 'revive' || action === 'retry' || action === 'rerun') {
    target.run.state = 'RUNNING';
    target.run.error = null;
    target.run.completedAt = null;
    if (action === 'rerun') target.run.generation = (target.run.generation ?? 0) + 1;
  } else if (action === 'cancel') {
    target.run.cancelRequested = true;
    target.run.state = 'CANCELLED';
    target.run.completedAt = new Date().toISOString();
  } else if (action === 'terminate') {
    target.run.state = 'TERMINATED';
    target.run.error = reason ? JSON.stringify({ message: reason }) : target.run.error;
    target.run.completedAt = new Date().toISOString();
  }
  target.run.updatedAt = new Date().toISOString();
  return true;
}

export function getFixtureFeeds(): FeedSummary[] {
  return Object.values(fixtureFeeds).map((f) => ({
    name: f.name,
    paused: f.paused,
    partitionCount: f.partitions.length,
    activeLeases: f.partitions.filter((p) => p.leaseActive).length,
    errorCount: f.partitions.reduce((sum, p) => sum + p.consecutiveErrors, 0),
    totalProcessed: f.partitions.reduce((sum, p) => sum + p.itemsProcessed, 0),
    pendingReplays: f.replays.filter((r) => r.state === 'PENDING' || r.state === 'RUNNING').length,
    lastUpdatedAt: f.partitions[0]?.updatedAt ?? null,
  }));
}

export function getFixtureFeedDetail(name: string): FeedDetail | null {
  return fixtureFeeds[name] ?? null;
}

export function getFixtureSchedules(): ScheduleSummary[] {
  return fixtureSchedules;
}

export function mutateFixtureTopicPause(topic: string, paused: boolean): void {
  if (paused) pausedTopics.add(topic);
  else pausedTopics.delete(topic);
}

export function mutateFixtureTaskState(id: number, state: TaskState): boolean {
  const task = fixtureTasksData.find((t) => t.id === id);
  if (!task) return false;
  task.state = state;
  task.updatedAt = new Date().toISOString();
  return true;
}

export function mutateFixtureFeedPause(name: string, paused: boolean): void {
  const feed = fixtureFeeds[name];
  if (feed) feed.paused = paused;
}

export function mutateFixtureFeedPartitionPause(name: string, partition: string, paused: boolean): void {
  const p = fixtureFeeds[name]?.partitions.find((row) => row.partitionKey === partition);
  if (p) {
    p.paused = paused;
    p.leaseActive = !paused;
  }
}

export function mutateFixtureFeedSeek(
  name: string,
  partition: string,
  target: { cursor?: string; time?: string; position?: 'beginning' | 'latest' },
): void {
  const p = fixtureFeeds[name]?.partitions.find((row) => row.partitionKey === partition);
  if (!p) return;
  if (target.cursor) p.cursor = target.cursor;
  else if (target.time) p.cursor = target.time;
  else if (target.position === 'beginning') p.cursor = 'seq:0';
  else if (target.position === 'latest') p.cursor = 'seq:latest';
}

export function mutateFixtureFeedReplayStart(
  name: string,
  params: { partition: string; fromCursor?: string; toCursor?: string; fromTime?: string; toTime?: string },
): string {
  const feed = fixtureFeeds[name];
  const id = `replay-${Date.now()}`;
  if (feed) {
    feed.replays.unshift({
      id,
      feedName: name,
      partitionKey: params.partition,
      fromCursor: params.fromCursor ?? params.fromTime ?? '0',
      toCursor: params.toCursor ?? params.toTime ?? null,
      state: 'PENDING',
      itemsReplayed: 0,
      error: null,
      createdAt: new Date().toISOString(),
      completedAt: null,
    });
  }
  return id;
}

export function mutateFixtureFeedReplayCancel(name: string, replayId: string): boolean {
  const r = fixtureFeeds[name]?.replays.find((row) => row.id === replayId);
  if (!r) return false;
  r.state = 'CANCELLED';
  r.completedAt = new Date().toISOString();
  return true;
}

export function getFixtureFeedPeek(
  name: string,
  partition: string,
  params: { from?: 'current' | 'beginning' | 'latest'; cursor?: string; backward?: boolean; limit?: number },
): FeedPeekPage {
  const cursor = params.cursor ?? (params.from === 'beginning' ? 'seq:0' : 'seq:9841205');
  return {
    feed: name,
    partition,
    cursor,
    entries: [
      { id: 1, cursor, sample: true, note: 'fixture peek entry' },
      { id: 2, cursor: `${cursor}+1`, sample: true, note: 'fixture peek entry' },
    ],
    nextCursor: `${cursor}+2`,
    more: true,
  };
}

export function mutateFixtureSchedulePause(name: string, paused: boolean): void {
  const sched = fixtureSchedules.find((s) => s.name === name);
  if (sched) sched.paused = paused;
}

export function previewFixtureBulk(
  action: BulkAction,
  params: { topic?: string; state?: string },
): BulkPreview {
  const effectiveState =
    action === 'retry' || action === 'delete'
      ? 'FAILED'
      : action === 'resume'
        ? 'SUSPENDED'
        : params.state && ['READY', 'RUNNING', 'RETRY', 'SUSPENDED'].includes(params.state)
          ? params.state
          : undefined;
  const targets: Record<BulkAction, TaskState[]> = {
    retry: ['FAILED'],
    delete: ['FAILED'],
    cancel: ['READY', 'RUNNING', 'RETRY', 'SUSPENDED'],
    suspend: ['READY', 'RETRY'],
    resume: ['SUSPENDED'],
  };
  const matched = getFixtureTasks({ topic: params.topic, state: effectiveState }).filter((t) =>
    targets[action].includes(t.state),
  );
  return { count: matched.length, ids: matched.map((t) => t.id) };
}
