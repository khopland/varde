import type {
  AdminAction,
  BatchSummary,
  AttemptSummary,
  BulkAction,
  BulkPreview,
  Capabilities,
  DecodeCheck,
  FeedDetail,
  FeedPeekPage,
  FeedSummary,
  FlowAction,
  FlowRunDetail,
  FlowRunSummary,
  FlowSignalDelivery,
  FlowSignalRequest,
  FlowSnapshot,
  FlowWorkflowCounts,
  Diagnosis,
  IndexStats,
  NodeSummary,
  Overview,
  ConcurrencyEntry,
  RateLimitEntry,
  ScheduleSummary,
  SnapshotPoint,
  TaskDetail,
  TaskReason,
  TaskState,
  TaskSummary,
} from './types';

const now = Date.now();
const iso = (offsetSec: number) => new Date(now + offsetSec * 1000).toISOString();

export const fixtureCapabilities: Capabilities = {
  flows: true,
  feeds: true,
  feedAdmin: true,
  schedules: true,
  canMutate: true,
  seesPayloads: true,
};

const fixtureTasksData: TaskDetail[] = [
  {
    id: 1001,
    topic: 'orders.ingest',
    state: 'DONE',
    attempt: 1,
    priority: 10,
    identifier: 'order-2026-88412',
    runAt: iso(-180),
    lockedBy: null,
    createdAt: iso(-185),
    updatedAt: iso(-174),
    completedAt: iso(-174),
    parentId: null,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ orderId: 'ORD-88412', customerId: 'cust_901', totalNok: 14950, items: 4 }),
    headers: JSON.stringify({ traceId: 'tr-991a7c', source: 'checkout-api' }),
  },
  {
    id: 1002,
    topic: 'payments.authorize',
    state: 'DONE',
    attempt: 1,
    priority: 10,
    identifier: 'pay-88412',
    runAt: iso(-173),
    lockedBy: null,
    createdAt: iso(-174),
    updatedAt: iso(-168),
    completedAt: iso(-168),
    parentId: 1001,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ orderId: 'ORD-88412', amountNok: 14950, provider: 'vipps' }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
  },
  {
    id: 1003,
    topic: 'inventory.reserve',
    state: 'RUNNING',
    attempt: 2,
    priority: 5,
    identifier: 'inv-88412',
    runAt: iso(-15),
    lockedBy: 'varde-worker-eu-01',
    createdAt: iso(-174),
    updatedAt: iso(-3),
    completedAt: null,
    parentId: 1001,
    rootId: 1001,
    lastError: 'Temporary lock timeout on warehouse_oslo_02',
    progress: { percent: 60, detail: 'Reserved 3 of 4 SKUs', at: iso(-2) },
    payload: JSON.stringify({ orderId: 'ORD-88412', warehouse: 'oslo-02', skus: ['SKU-11', 'SKU-24', 'SKU-90', 'SKU-99'] }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
  },
  {
    id: 1004,
    topic: 'shipping.quote',
    state: 'RETRY',
    attempt: 3,
    priority: 0,
    identifier: 'ship-88412',
    runAt: iso(42),
    lockedBy: null,
    createdAt: iso(-174),
    updatedAt: iso(-20),
    completedAt: null,
    parentId: 1001,
    rootId: 1001,
    lastError: 'HTTP 503 from carrier-gateway.bring.no (timeout after 5000ms)',
    payload: JSON.stringify({ orderId: 'ORD-88412', postalCode: '0150', weightGrams: 2400 }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
  },
  {
    id: 1005,
    topic: 'invoices.pdf',
    state: 'FAILED',
    attempt: 5,
    priority: 0,
    identifier: 'inv-pdf-88390',
    runAt: iso(-600),
    lockedBy: null,
    createdAt: iso(-900),
    updatedAt: iso(-580),
    completedAt: iso(-580),
    parentId: 1002,
    rootId: 1001,
    lastError: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
    payload: JSON.stringify({ orderId: 'ORD-88390', orgNumber: '999888777', locale: 'nb-NO' }),
    headers: JSON.stringify({ traceId: 'tr-782b1d' }),
  },
  {
    id: 1006,
    topic: 'notifications.email',
    state: 'READY',
    attempt: 0,
    priority: 0,
    identifier: 'mail-88412',
    runAt: iso(-4),
    lockedBy: null,
    createdAt: iso(-10),
    updatedAt: iso(-10),
    completedAt: null,
    parentId: 1002,
    rootId: 1001,
    lastError: null,
    payload: JSON.stringify({ template: 'payment-receipt', to: 'ops@example.org', orderId: 'ORD-88412' }),
    headers: JSON.stringify({ traceId: 'tr-991a7c' }),
  },
  {
    id: 1007,
    topic: 'ledger.reconcile',
    state: 'FAILED',
    attempt: 4,
    priority: 15,
    identifier: 'reconcile-2026-04-20',
    runAt: iso(-1200),
    lockedBy: null,
    createdAt: iso(-1500),
    updatedAt: iso(-1150),
    completedAt: iso(-1150),
    parentId: null,
    rootId: 1007,
    lastError: 'Balance mismatch: expected 418920.00 NOK, actual 418915.50 NOK (delta -4.50)',
    payload: JSON.stringify({ date: '2026-04-20', currency: 'NOK', account: '1920-clearing' }),
    headers: JSON.stringify({ traceId: 'tr-510f0a' }),
  },
  {
    id: 1008,
    topic: 'notifications.email',
    state: 'READY',
    attempt: 0,
    priority: 0,
    identifier: null,
    runAt: iso(-1),
    lockedBy: null,
    createdAt: iso(-5),
    updatedAt: iso(-5),
    completedAt: null,
    parentId: null,
    rootId: 1008,
    lastError: null,
    payload: JSON.stringify({ template: 'daily-digest', to: 'team@example.org' }),
    headers: null,
  },
];

const fixtureAttempts: Record<number, AttemptSummary[]> = {
  1003: [
    {
      attempt: 1,
      nodeId: 'varde-worker-eu-02',
      failedAt: iso(-155),
      outcome: 'RETRY',
      error: 'Temporary lock timeout on warehouse_oslo_02',
      trace: null,
      logs: [],
      logsHidden: false,
    },
  ],
  1005: [
    {
      attempt: 1,
      nodeId: 'varde-worker-eu-01',
      failedAt: iso(-889),
      outcome: 'RETRY',
      error: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
      trace: null,
      logs: [],
      logsHidden: false,
    },
    {
      attempt: 5,
      nodeId: 'varde-worker-eu-02',
      failedAt: iso(-580),
      outcome: 'FAILED',
      error: 'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
      trace: [
        'java.lang.IllegalStateException: Missing VAT registration number for org 999888777',
        '\tat com.example.billing.Invoices.vatNumber(Invoices.java:88)',
        '\tat com.example.billing.InvoiceHandler.handle(InvoiceHandler.java:31)',
        '\t... 6 more',
      ].join('\n'),
      logs: [
        { at: iso(-581), level: 'INFO', logger: 'com.example.billing.InvoiceHandler', message: 'Invoicing order 88121 for org 999888777' },
        { at: iso(-580), level: 'WARN', logger: 'com.example.billing.Invoices', message: 'The company register has no VAT number for org 999888777' },
      ],
      logsHidden: false,
    },
  ],
};

const fixtureRateLimits: RateLimitEntry[] = [
  { topic: 'shipping.quote', ratePerSec: 25, burst: 50, refilledAt: iso(-1) },
  { topic: 'notifications.email', ratePerSec: 100, burst: 250, refilledAt: iso(-1) },
];

let fixtureConcurrencies: ConcurrencyEntry[] = [
  { topic: 'payments.authorize', perNode: null, cluster: 12, updatedAt: iso(-30), updatedBy: 'ola' },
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
      parentRunId: null,
      rootRunId: 'flw_01JRX8K2M9A4P0',
      createdAt: iso(-185),
      updatedAt: iso(-15),
      completedAt: null,
    },
    events: [
      { stepPath: 'validate-order', branchPath: '', seq: 1, kind: 'STEP', status: 'OK', stepName: 'validate-order', payloadJson: JSON.stringify({ ok: true }), createdAt: iso(-178) },
      { stepPath: 'authorize-payment', branchPath: '', seq: 2, kind: 'STEP', status: 'OK', stepName: 'authorize-payment', payloadJson: JSON.stringify({ authRef: 'vp_772189' }), createdAt: iso(-168) },
      { stepPath: 'prepare[0]/reserve-inventory', branchPath: 'prepare[0]', seq: 3, kind: 'CHILD_START', status: 'OK', stepName: 'reserve-inventory', payloadJson: null, createdAt: iso(-167) },
      { stepPath: 'prepare[1]/request-shipping-quote', branchPath: 'prepare[1]', seq: 4, kind: 'STEP', status: 'OK', stepName: 'request-shipping-quote', payloadJson: null, createdAt: iso(-165) },
      { stepPath: 'await-warehouse-pack', branchPath: '', seq: 5, kind: 'SIGNAL', status: 'PENDING', stepName: 'await-warehouse-pack', payloadJson: JSON.stringify({ signal: 'warehouse.packed' }), createdAt: iso(-15) },
    ],
    state: {
      paymentRef: '"vp_772189"',
      warehouse: '"oslo-02"',
      shippingCarrier: '"bring-parcel"',
    },
    signals: [
      { id: 11, name: 'fraud.approved', payloadJson: JSON.stringify({ score: 0.02 }), receivedAt: iso(-170), consumedAt: iso(-169) },
    ],
    signalNames: ['fraud.approved', 'warehouse.packed'],
    replay: { resumesAt: ['await-warehouse-pack'], patches: { 'fraud-check-v2': false }, problems: [] },
    children: [
      {
        runId: 'flw_01JRX8K9B2C1D0',
        flowName: 'inventory-reservation',
        flowVersion: 1,
        state: 'RUNNING',
        inputJson: JSON.stringify({ warehouse: 'oslo-02', items: 4 }),
        outputJson: null,
        error: null,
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
      parentRunId: null,
      rootRunId: 'flw_01JRX7F1Q8Z2E9',
      createdAt: iso(-4200),
      updatedAt: iso(-3910),
      completedAt: iso(-3910),
    },
    events: [
      { stepPath: 'fetch-ledger', branchPath: '', seq: 1, kind: 'STEP', status: 'OK', stepName: 'fetch-ledger', payloadJson: null, createdAt: iso(-4100) },
      { stepPath: 'generate-payouts', branchPath: '', seq: 2, kind: 'STEP', status: 'OK', stepName: 'generate-payouts', payloadJson: null, createdAt: iso(-3980) },
    ],
    state: { settledCount: '412' },
    signals: [],
    children: [],
    signalNames: [],
    replay: { resumesAt: [], patches: {}, problems: [] },
  },
  {
    run: {
      runId: 'flw_01JRX9C4T7H3K2',
      flowName: 'order-fulfillment',
      flowVersion: 3,
      state: 'FAILED',
      businessKey: 'ORD-88430',
      inputJson: JSON.stringify({ orderId: 'ORD-88430', customerId: 'cust_377', amountNok: 2390 }),
      outputJson: null,
      error: JSON.stringify({ type: 'java.lang.IllegalStateException', message: 'card declined: insufficient funds' }),
      parentRunId: null,
      rootRunId: 'flw_01JRX9C4T7H3K2',
      createdAt: iso(-95),
      updatedAt: iso(-90),
      completedAt: iso(-90),
    },
    events: [
      { stepPath: 'validate-order', branchPath: '', seq: 1, kind: 'STEP', status: 'OK', stepName: 'validate-order', durationMs: 42, payloadJson: JSON.stringify({ ok: true }), createdAt: iso(-94) },
      { stepPath: 'fraud-check-v2', branchPath: '', seq: 2, kind: 'BRANCH', status: 'OK', stepName: 'fraud-check-v2', payloadJson: '0', createdAt: iso(-93) },
      { stepPath: 'score', branchPath: '', seq: 3, kind: 'STEP', status: 'OK', stepName: 'score', durationMs: 310, payloadJson: JSON.stringify({ score: 0.11 }), createdAt: iso(-92) },
    ],
    state: {},
    signals: [],
    children: [],
    signalNames: ['fraud.approved', 'warehouse.packed'],
    replay: { resumesAt: ['authorize-payment'], patches: { 'fraud-check-v2': true }, problems: [] },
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
        createdAt: iso(-7200),
        completedAt: iso(-7110),
      },
    ],
    history: [
      { id: 101, feedName: 'customer-events', partitionKey: 'p-0', cursor: 'seq:9841205', recordedAt: iso(-5) },
      { id: 100, feedName: 'customer-events', partitionKey: 'p-1', cursor: 'seq:9840998', recordedAt: iso(-12) },
      { id: 99, feedName: 'customer-events', partitionKey: 'p-0', cursor: 'seq:9841063', recordedAt: iso(-65) },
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
        consecutiveErrors: 0,
        lastError: null,
        nextPollAt: null,
        itemsProcessed: 12980,
        updatedAt: iso(-310),
      },
    ],
    replays: [],
    history: [
      { id: 88, feedName: 'billing-updates', partitionKey: 'default', cursor: '2026-04-20T09:15:00Z#441', recordedAt: iso(-310) },
    ],
  },
};

const fixtureSchedules: ScheduleSummary[] = [
  {
    name: 'nightly-ledger-reconcile',
    topic: 'ledger.reconcile',
    cron: '0 2 * * *',
    timezone: 'Europe/Oslo',
    paused: false,
    nextRunAt: iso(28800),
    lastRunAt: iso(-57600),
    updatedAt: iso(-57600),
  },
  {
    name: 'hourly-digest-mail',
    topic: 'notifications.email',
    cron: '0 * * * *',
    timezone: 'UTC',
    paused: false,
    nextRunAt: iso(1920),
    lastRunAt: iso(-1680),
    updatedAt: iso(-1680),
  },
  {
    name: 'weekly-archive-prune',
    topic: 'maintenance.prune',
    cron: '30 4 * * 0',
    timezone: 'UTC',
    paused: true,
    nextRunAt: iso(259200),
    lastRunAt: iso(-345600),
    updatedAt: iso(-345600),
  },
];

const fixtureNodes: NodeSummary[] = [
  {
    nodeId: 'varde-worker-eu-01',
    lastSeenAt: iso(-2),
    startedAt: iso(-86400),
    live: true,
    topics: ['orders.ingest', 'payments.authorize'],
  },
  { nodeId: 'varde-worker-eu-02', lastSeenAt: iso(-3), startedAt: iso(-86300), live: true, topics: ['invoices.pdf', 'ledger.reconcile'] },
  {
    nodeId: 'varde-worker-eu-03',
    lastSeenAt: iso(-420),
    startedAt: iso(-172800),
    live: false,
    topics: ['orders.ingest', 'payments.authorize'],
  },
];

const fixtureIndexStats: IndexStats[] = [
  { indexName: 'run_queue_ready_idx', indexBytes: 18_432_000, estimatedBloat: 0.08, valid: true },
  { indexName: 'run_queue_pkey', indexBytes: 24_576_000, estimatedBloat: 0.46, valid: true },
  { indexName: 'run_queue_scheduled_idx', indexBytes: 9_216_000, estimatedBloat: 0, valid: true },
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
    oldestReadyAgeMs: Math.round(450 + Math.abs(Math.sin(i / 2)) * 2100),
  };
});

const pausedTopics = new Set<string>(['invoices.pdf']);

export function getFixtureOverview(): Overview {
  const byTopic = new Map<string, { ready: number; running: number; retry: number; suspended: number; failed: number }>();
  for (const t of fixtureTasksData) {
    const cur = byTopic.get(t.topic) ?? { ready: 0, running: 0, retry: 0, suspended: 0, failed: 0 };
    if (t.state === 'READY') cur.ready++;
    else if (t.state === 'RUNNING') cur.running++;
    else if (t.state === 'RETRY') cur.retry++;
    else if (t.state === 'SUSPENDED') cur.suspended++;
    else if (t.state === 'FAILED') cur.failed++;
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
    liveNodes: fixtureNodes.filter((n) => n.live).length,
    pausedTopics: pausedTopics.size,
    topics,
  };
}

export function getFixtureTasks(params: { topic?: string; state?: string; identifier?: string }): TaskSummary[] {
  return fixtureTasksData.filter((t) => {
    if (params.topic && t.topic !== params.topic) return false;
    if (params.state && t.state !== params.state) return false;
    if (params.identifier && t.identifier !== params.identifier) return false;
    return true;
  });
}

export function getFixtureTaskDetail(id: number): TaskDetail | null {
  return fixtureTasksData.find((t) => t.id === id) ?? null;
}

/** The fixtures' dead letters: those whose payload is not JSON do not decode. */
export function getFixtureDecodeChecks(topic: string): DecodeCheck[] {
  return fixtureTasksData
    .filter((t) => t.topic === topic && t.state === 'FAILED')
    .map((t) => {
      let error: string | null = null;
      try {
        if (t.payload != null) JSON.parse(t.payload);
      } catch (e) {
        error = e instanceof Error ? e.message : 'does not decode';
      }
      return { taskId: t.id, contentType: t.contentType ?? 'json', decodes: error == null, error };
    });
}

export function getFixtureReasons(id: number): TaskReason[] {
  switch (fixtureTasksData.find((t) => t.id === id)?.state) {
    case 'READY':
      return [{ cause: 'KEY_RUNNING', message: 'Task 1003 of the same key runs on node varde-worker-eu-01', taskId: 1003 }];
    case 'RETRY':
      return [{ cause: 'SCHEDULED', message: 'It has failed 1 time, and is tried again in a minute', taskId: null }];
    case 'RUNNING':
      return [{ cause: 'RUNNING', message: 'Node varde-worker-eu-01 runs it, attempt 2', taskId: null }];
    case 'SUSPENDED':
      return [{ cause: 'SUSPENDED', message: 'It is suspended', taskId: null }];
    default:
      return [{ cause: 'FINISHED', message: 'It has finished', taskId: null }];
  }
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

const fixtureBatches: BatchSummary[] = [
  {
    batchId: 42,
    name: 'nightly-import-2026-12-20',
    state: 'SEALED',
    total: 1200,
    pending: 37,
    succeeded: 1150,
    deadLettered: 3,
    cancelled: 0,
    filtered: 10,
    expired: 0,
    onCompleteTopic: 'import-finished',
    onCompleteIdentifier: 'nightly-import-2026-12-20',
    createdAt: new Date(Date.now() - 40 * 60_000).toISOString(),
    sealedAt: new Date(Date.now() - 30 * 60_000).toISOString(),
    completedAt: null,
  },
  {
    batchId: 41,
    name: 'invoice-run-december',
    state: 'COMPLETED',
    total: 320,
    pending: 0,
    succeeded: 318,
    deadLettered: 2,
    cancelled: 0,
    filtered: 0,
    expired: 0,
    onCompleteTopic: 'invoices-sent',
    onCompleteIdentifier: 'december',
    createdAt: new Date(Date.now() - 26 * 3_600_000).toISOString(),
    sealedAt: new Date(Date.now() - 26 * 3_600_000).toISOString(),
    completedAt: new Date(Date.now() - 25 * 3_600_000).toISOString(),
  },
];

export function getFixtureBatches(): BatchSummary[] {
  return fixtureBatches;
}

export function cancelFixtureBatch(batchId: number): boolean {
  const batch = fixtureBatches.find((b) => b.batchId === batchId);
  if (!batch || (batch.state !== 'OPEN' && batch.state !== 'SEALED')) return false;
  batch.cancelled += batch.pending;
  batch.pending = 0;
  batch.state = 'CANCELLED';
  batch.completedAt = new Date().toISOString();
  return true;
}

export function getFixtureNodes(): NodeSummary[] {
  return fixtureNodes;
}

export function getFixtureSnapshots(): SnapshotPoint[] {
  return fixtureSnapshots;
}

export function getFixtureDiagnosis(): Diagnosis {
  return {
    at: iso(0),
    node: 'varde-worker-eu-01',
    findings: [
      {
        problem: 'CLEANUP_BLOCKED',
        message:
          "Session 48213 (user kari, psql) has had a transaction open for 42 min in the database shop, and is idle in transaction now. Until it ends, Postgres can't remove the rows of tasks that finish, and tasks start later the longer it lasts. The queue has 184,220 such rows now",
        advice:
          'See what it does with SELECT query FROM pg_stat_activity WHERE pid = 48213, and end it with SELECT pg_terminate_backend(48213) if it can be ended. Set idle_in_transaction_session_timeout for that user to keep it from happening again.',
        topic: null,
        taskId: null,
        since: iso(-2520),
      },
      {
        problem: 'TOPIC_PAUSED',
        message:
          '18 tasks wait on "invoices.pdf", the longest for 25 min (task 1042). The topic is paused by kari: the ERP is down',
        advice: 'Resume the topic when what it was paused for is over.',
        topic: 'invoices.pdf',
        taskId: null,
        since: iso(-1500),
      },
      {
        problem: 'NOT_CHECKED',
        message:
          "The database user varde may not see what 3 sessions of other users do, so Varde can't tell how long their transactions have been open. One that stays open keeps Postgres from cleaning up",
        advice:
          'Run GRANT pg_read_all_stats TO varde as an administrator of the database. Until then, a transaction is listed here only once 500,000 others have begun after it.',
        topic: null,
        taskId: null,
        since: null,
      },
    ],
  };
}

const fixtureHistory: AdminAction[] = [
  { kind: 'PAUSE_TOPIC', topic: 'payments.authorize', who: 'kari', detail: 'the ERP is down', tasks: 0, taskIds: [], minutes: 25 },
  { kind: 'SUSPEND', topic: 'payments.authorize', who: 'kari', detail: 'wrong VAT number', tasks: 1, taskIds: [1005], minutes: 31 },
  { kind: 'REVIVE', topic: 'payments.authorize', who: 'ola', detail: null, tasks: 120, taskIds: [871, 872, 875], copyIds: [1001, 1002, 1003], minutes: 90 },
  { kind: 'REVIVE', topic: 'payments.authorize', who: 'ola', detail: null, tasks: 500, taskIds: [310, 311, 312], copyIds: [980, 981, 982], minutes: 90 },
  { kind: 'SET_RATE_LIMIT', topic: 'payments.authorize', who: 'ola', detail: '25 per 1s, burst 50', tasks: 0, taskIds: [], minutes: 95 },
  { kind: 'CANCEL_BATCH', topic: null, batchId: 39, who: 'kari', detail: 'nightly-import-2026-12-19', tasks: 412, taskIds: [], minutes: 1_500 },
  { kind: 'RUN_NOW', topic: 'inventory.reserve', who: null, detail: null, tasks: 3, taskIds: [1002, 1004, 1006], minutes: 2_900 },
].map(({ minutes, ...action }, i) => ({
  batchId: null,
  copyIds: [],
  ...action,
  id: 100 - i,
  at: iso(-minutes * 60),
  node: 'varde-worker-eu-01',
}));

export function getFixtureHistory(params: { taskId?: number; topic?: string }): AdminAction[] {
  const { taskId, topic } = params;
  if (taskId == null) return fixtureHistory.filter((a) => topic == null || a.topic === topic);
  return fixtureHistory.flatMap((a) => {
    const i = Math.max(a.taskIds.indexOf(taskId), a.copyIds.indexOf(taskId));
    return i < 0 ? [] : [{ ...a, taskIds: a.taskIds.slice(i, i + 1), copyIds: a.copyIds.slice(i, i + 1) }];
  });
}

export function getFixtureIndexStats(): IndexStats[] {
  return fixtureIndexStats;
}

export function getFixtureConcurrencies(): ConcurrencyEntry[] {
  return fixtureConcurrencies;
}

export function setFixtureConcurrency(topic: string, perNode: number | null, cluster: number | null) {
  fixtureConcurrencies = fixtureConcurrencies.filter((c) => c.topic !== topic);
  if (perNode != null || cluster != null) {
    fixtureConcurrencies.push({ topic, perNode, cluster, updatedAt: new Date().toISOString(), updatedBy: null });
  }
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

export function resetFixtureFlowToStep(runId: string, stepPath: string): boolean {
  const target = fixtureFlows.find((f) => f.run.runId === runId);
  if (!target || !['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED', 'STUCK'].includes(target.run.state)) return false;
  const at = target.events.findIndex((e) => e.stepPath === stepPath || e.stepPath.startsWith(`${stepPath}/`));
  if (at >= 0) target.events = target.events.slice(0, at);
  target.run.state = 'RUNNING';
  target.run.error = null;
  target.run.completedAt = null;
  target.run.updatedAt = new Date().toISOString();
  return true;
}

export function signalFixtureFlow(runId: string, signal: FlowSignalRequest): FlowSignalDelivery {
  const target = fixtureFlows.find((f) => f.run.runId === runId);
  if (!target) return 'NOT_FOUND';
  if (['COMPLETED', 'FAILED', 'CANCELLED', 'TERMINATED'].includes(target.run.state)) return 'RUN_FINISHED';
  if (!target.signalNames.includes(signal.name)) {
    throw new Error(`No step of workflow '${target.run.flowName}' waits for signal '${signal.name}'`);
  }
  const dedupKey = signal.dedupKey?.trim() || null;
  if (dedupKey && target.signals.some((s) => s.name === signal.name && s.dedupKey === dedupKey)) return 'DUPLICATE';
  target.signals.push({
    id: Math.max(0, ...target.signals.map((s) => s.id)) + 1,
    name: signal.name,
    dedupKey,
    payloadJson: signal.payloadJson.trim() || null,
    receivedAt: new Date().toISOString(),
    consumedAt: null,
  });
  return 'DELIVERED';
}

export function getFixtureFlowSnapshot(runId: string): FlowSnapshot | null {
  const target = fixtureFlows.find((f) => f.run.runId === runId);
  if (!target) return null;
  return {
    fileName: `${target.run.flowName}-${target.run.businessKey ?? target.run.runId}.run`,
    snapshot: `varde-run-snapshot 1\nworkflow ${target.run.flowName}\nrun ${target.run.runId}\nstatus ${target.run.state}\njournal\n(demo data)\n`,
  };
}

export function getFixtureFeeds(): FeedSummary[] {
  return Object.values(fixtureFeeds).map((f) => ({
    name: f.name,
    paused: f.paused,
    partitionCount: f.partitions.length,
    activeLeases: f.partitions.filter((p) => !p.paused).length,
    errorCount: f.partitions.reduce((sum, p) => sum + p.consecutiveErrors, 0),
    totalProcessed: f.partitions.reduce((sum, p) => sum + p.itemsProcessed, 0),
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
  if (p) p.paused = paused;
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

export function mutateFixtureScheduleRun(name: string): boolean {
  const sched = fixtureSchedules.find((s) => s.name === name);
  if (sched) sched.lastRunAt = iso(0);
  return sched !== undefined;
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
