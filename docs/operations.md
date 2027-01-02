# Operations

Finding out what is wrong and doing something about it. See also the [dashboard and endpoints](dashboard.md),
[monitoring](monitoring.md), and [cost and database maintenance](database.md).

## Something is wrong

Open **Diagnosis** in the [dashboard](dashboard.md#dashboard-varde-ui), or ask any node:

```java
varde.admin().diagnose().findings().forEach(f -> System.out.println(f.message() + ". " + f.advice()));
// 18 tasks wait on "invoices", the longest for 25 min (task 1042). The topic is paused by kari: the ERP is down.
// Resume the topic when what it was paused for is over.
```

Each finding says what is wrong and what to do about it, and names the topic and the task if it is about one. What holds back the
most comes first. No finding means that all of this was looked at, and is fine. `GET /varde/admin/diagnose` returns the same as
JSON.

| `Problem` | Listed when |
|---|---|
| `DATABASE` | The node gets no answer from the database |
| `NODE_DOWN` | The node has stopped, its last heartbeat failed, or it has lost its lease |
| `NO_NODE`, `NO_HANDLER`, `TOPIC_PAUSED` | Tasks have waited for a minute, and nobody runs them |
| `KEY_BLOCKED` | They wait behind a dead letter, a suspended task or a retry of the same key |
| `GATE` | They wait for a rate limit or another claim gate |
| `BACKLOG` | Nothing blocks them: more tasks come in than are handled |
| `FAILING` | 10 tasks of a topic or more have failed and wait for another attempt |
| `CLEANUP_BLOCKED` | A [transaction has been open](database.md#long-transactions) for 5 minutes |
| `POOL_TOO_SMALL` | Within the last 5 minutes, a database call of the node had to wait a second or more for a connection from the pool, and Postgres does answer |
| `HEALTH_LIMIT` | All topics together have more tasks than [`maxTotalQueueSize`](monitoring.md#health) |
| `SETTINGS_DIFFER` | The node's topic options are not the stored ones |
| `NO_NOTIFICATIONS` | The node doesn't hear when others push, and only polls |
| `NOT_CHECKED` | Something could not be checked, and why |

Connections, notifications, claim gates and settings are those of the node you ask. A cause that is not listed there may be on
another node.

Postgres hides what the sessions of other users do from an ordinary user. If there are any, `diagnose` says so with
`NOT_CHECKED`, and lists a transaction of theirs only once 500,000 others have begun after it. To let it see how long they have
been open, run `GRANT pg_read_all_stats TO <Varde's user>`.

It reads the first 1,000 waiting tasks of each topic. That took 8 ms with 200,000 tasks in 20 topics, and takes up to
10 seconds if the database hardly answers, or 3 more if the pool is used up as well. Schedules have a page of their own.

### Diagnostic codes

Startup errors (`VardeSetupException`), runtime errors (`UnreadablePayloadException`),
`VardeHealth`, and `Diagnosis.Finding` attach a structured `Diagnostic` with a stable code, side-by-side comparisons, and
copy-pasteable fixes. Spring Boot's `VardeSetupFailureAnalyzer` renders ANSI colors when `spring.output.ansi.enabled` is active
and plain text in logs.

| Range | Subsystem | Examples |
|---|---|---|
| `VRD-E101`–`VRD-E199` | Database, Postgres & Schema | `E101` DB unreachable, `E102` Postgres < 15, `E103` missing schema scripts, `E104` schema newer than app, `E105` pre-0.4 schema, `E106` missing DB privileges |
| `VRD-E201`–`VRD-E299` | Topic Options & Drift | `E201` topic options drift at same `settingsVersion`, `E202` unknown topic override, `E203` producer-only override, `E204` producer-only with globs, `E205` unmatched glob, `E206` `REPLACE` on non-replaceable topic, `E207` `onDeadLetter` with another payload type, `E208` `onDeadLetter` in a circle |
| `VRD-E301`–`VRD-E399` | Registration & Spring | `E301` duplicate topic registration, `E304` `@VardeScheduled` signature mismatch, `E307` late bean registration, `E308` missing `varde-recurring` |
| `VRD-E401`–`VRD-E499` | Codecs & Payloads | `E401` no `PayloadCodec` registered, `E402` unreadable payload, `E403` payload exceeds `maxPayloadBytes` |
| `VRD-E501`–`VRD-E599` | Transactions | `E501` active transaction bound to a different `DataSource` |
| `VRD-W101`–`VRD-W599` | Runtime Health & Diagnosis | `W101` cleanup blocked, `W201` rolling-deploy topic drift, `W202` no node handles topic, `W501` `maxDbInFlight > maximumPoolSize`, `W502` connection pool waits, `W503` `LISTEN` notifications deaf |

## `VardeAdmin`

`varde.admin()` does everything an operator needs. `admin.tasks(...)` picks tasks to act on, `admin.topic(...)` picks a topic,
`admin.batches()` has the batches, `admin.cluster()` what can be read about every topic and node, and `admin` itself the rest.
Actions that make work runnable wake workers on every node, even when you call them from a service that doesn't process the
topic.

```java
VardeAdmin admin = varde.admin();
admin.topic(Topics.ORDERS).pause("the ERP is down", "kari");
admin.tasks(4711, 4712).cancel();
```

| Need | Methods |
|---|---|
| **Some tasks:** `admin.tasks(ids...)`, `admin.tasks(selector)` | |
| Run them | `revive` (dead letters), `runNow` (delayed ones), `resume` (suspended ones) |
| Hold or move them | `suspend`, `reschedule`, `reprioritize` (not on `SINGULAR` topics) |
| Remove them | `cancel`, `discard` (dead letters, with an optional reason and name) |
| **A topic:** `admin.topic(Topics.ORDERS)`, `admin.topic("orders")` | |
| Look at it | `stats`, `queuedTasks`, `activeTasks`, `deadLetters`, [`deadLetterGroups`](#dead-letters-by-cause-and-reviving-them-slowly), `recentOutcomes`, `outcomes`, `outcomeCounts` |
| Hold it, on every node | `pause`, `resume` |
| Run more or fewer at once | [`setConcurrency`, `clearConcurrency`, `concurrency`](#change-the-concurrency) |
| Change it | `tasks(ids...)`, which ignores ids of other topics, `pushRaw`, `delete` |
| **Batches:** `admin.batches()` | `list`, `get`, `cancel`, and `findByKey` and `cancelByKey` for those with a [key](tasks.md#batches) |
| **Every topic and node:** `admin.cluster()` | `topics`, `nodes`, `queueSnapshots`, `queuedTasks`, `outcomeCounts`, `concurrencies`, `indexStats` |
| **Everything else:** `admin` | |
| Find out what is wrong | [`diagnose`](#something-is-wrong) |
| Find out why a task does not run | `explain` |
| Find a task | `find`, `searchByIdentifier`, `lineage` (its parents and children), `attemptErrors` (its latest 20 errors; from the second on, or once it is a dead letter, the last one has its stack trace), `resolveTaskId` |
| Run one in a test | [`exportTask`](testing.md#a-task-from-production) |
| Run one again | `replay` (a finished task), [`reviveWithPayload`](#fix-a-dead-letters-payload) (a dead letter, with another payload) |
| Try a bulk action first | `count`, `preview`, `query`, [`checkDecode`](#check-payloads-before-a-deploy) (do the payloads still decode?) |
| Find out who did what | [`history`](#who-did-what), and `by` to say who you are |

`replay(taskId)` pushes a finished task again from its retained outcome; `replay(taskId, completedAt)` does so only if
that outcome finished at that time.

`cancel` finishes waiting tasks as `CANCELLED` and asks running ones to stop (`task.isCancelRequested()`).

`RateLimitAdmin.of(varde)` of `varde-ratelimit` changes [rate limits](schedules.md#rate-limits-varde-ratelimit) with `set` and
`clear`, and reads them with `get` and `list`. `set` needs a [`RateLimit`](schedules.md#rate-limits-varde-ratelimit) built with
`syncFromDatabase()`. Setting or clearing a limit wakes workers that the old limit held back on every node.

### Change the concurrency

```java
admin.topic("orders").setConcurrency(40);  // up to 40 at once on each node
admin.topic("orders").setConcurrency(s -> s.perNode(40).globalMax(120).batchSize(20));
admin.topic("orders").setConcurrency(s -> s.globalMax(60));   // cluster-wide cap only
admin.topic("orders").setConcurrency(s -> s.batchSize(25));   // claim batch size only
admin.topic("orders").clearConcurrency();  // back to what the code says
```

This changes a topic's [`concurrency`](tasks.md#options), cluster-wide `globalMax`, and/or claim `batchSize` without a
deploy. Running nodes follow with their next heartbeat, within `heartbeatInterval` (5 seconds), and log it. Nodes that
start later follow it too, until you clear it, so put values that should last in the code as well. Each call replaces the
topic's previous override.

- When you lower concurrency, tasks that run are left to finish, and new ones start once fewer run than the new limit.
- When you raise concurrency, new ones start at once, also next to a handler that takes long.
- When `globalMax` is set, each live node handling the topic takes its fair share (`globalMax / liveNodes` with remainder
  distributed across nodes), capped by `perNode` (or the topic's code `concurrency` when `perNode` is omitted) and floored at
  `1` per node in `TopicWorker` so work does not stall unless paused (when `AdaptiveConcurrency` is attached, it enforces the
  exact cluster share including `0` on surplus nodes).
- When `batchSize` is set, workers adjust how many tasks they claim per round trip (or per batch for a `BatchHandler`) while
  respecting the active concurrency limit.
- For batch handlers and pipelines, `perNode` and `globalMax` count batches.
- If [`AdaptiveConcurrency`](concurrency.md) manages the topic in per-topic mode, it automatically honors runtime `perNode`
  and `globalMax` overrides (raising or lowering its effective ceiling dynamically) and reverts to its configured defaults on
  `clearConcurrency()`.
- To run nothing at all, `pause` the topic. The lowest value here is 1.
- A higher value can run out of database connections if the handlers use them; see
  [choosing `concurrency`](tasks.md#options).

The same is on the dashboard's Topics page, in `/varde/admin/concurrency/{topic}` (`GET`, `PUT` with any combination of
`perNode`, `globalMax`, and `batchSize`, `DELETE`), and in `/actuator/varde/{topic}` as the actions `concurrency` and
`clear-concurrency`.

### Why doesn't this task run?

```java
admin.explain(4711).ifPresent(e -> e.reasons().forEach(reason -> System.out.println(reason.message())));
// Task 4702 of the same key comes first, and is tried again at 2026-12-23T12:41:07Z
```

`explain` goes through the rules of a claim: whether any node handles the topic, the topic is paused, the task suspended or
not due yet, another task of its key running, waiting for a retry or blocking the key, and how many tasks are ahead of it.
For a task that is ready it also says whether a claim gate, such as a rate limit, or a lack of room holds back the topic on
the node you ask. Other nodes may differ, since each has its own gates. `GET /varde/admin/tasks/{id}/explain` and the
dashboard show the same.

### Who did what

Everything that is changed through `VardeAdmin` is written down with what it was, when, on which node and for how many tasks,
in the same transaction as the change. Say who does it with `by`:

```java
admin.by("kari").tasks(4711).cancel();
admin.history().ofTask(4711, null, 20).forEach(a -> System.out.println(a.at() + " " + a.kind() + " by " + a.who()));
// 2026-12-23T12:41:07Z CANCEL by kari
```

`by` also fills in who paused a topic or discarded a task when that call has no name of its own. Without `by`, the history has
the name given with such a call, or none.

- **The dashboard** gives the name of its [user](dashboard.md#who-may-do-what). It shows the history of a task in its panel, and that of a
  topic, or of all of them, on the Topics page.
- **`/varde/admin` and `/actuator/varde`** give the name of whoever is signed in to your application (the request's
  `Principal`). `GET /varde/admin/history` returns the history, for a `taskId` or a `topic` if you ask for one, `limit` at a time
  and older than `before`.
- `history().latest`, `ofTopic` and `ofTask` return the latest first. A topic's history stays when the topic is deleted. A
  revived or replayed task goes on under a new id, and both ids tell of it.

A call that changes nothing leaves nothing, and neither does what Varde does by itself, such as purging old outcomes. Schedules
and rate limits are not changed through `VardeAdmin`, so what the dashboard does to them is only in
[its log](dashboard.md#who-may-do-what). Actions are kept for `Varde.Builder.adminHistoryRetention` (`varde.admin-history-retention`,
30 days). With zero, none are written.

### Bulk actions

Pass task ids, or a `TaskSelector`: one topic, optional filters (identifier, state, time ranges, error text, headers,
outcome) and a `limit` of at most 10,000. One call is one statement. It skips rows that others have locked and returns how
many it changed, so loop until it returns 0:

```java
// A bad deploy dead-lettered 50k tasks with the same error
TaskSelector failed = TaskSelector.builder(Topics.ORDERS).errorContains("NoSuchMethodError").limit(1_000).build();
while (admin.tasks(failed).revive() > 0) { }

// A downstream outage: push the topic's queued tasks out by 30 minutes (compute the time once)
Instant runAt = Instant.now().plus(Duration.ofMinutes(30));
TaskSelector queued = TaskSelector.builder(Topics.ORDERS).limit(1_000).build();
while (admin.tasks(queued).reschedule(runAt) > 0) { }
```

`replay` is the exception: outcomes stay after a replay, so page with `ReplayResult.lastTaskId()` and bound the selector
with `completedBetween` (or `completedAfter` and `completedBefore`). A filter that makes no sense for an action is refused,
and so is a range whose lower bound is past its upper one.

### Fix a dead letter's payload

A dead letter whose payload is wrong, such as an order with a field that a bug left empty, can be revived with a corrected
one. The new task gets a new id and a new `idempotencyKey()`, starts without the
[signals](long-tasks.md#wait-for-a-signal) that the old one had got, and the history records the revive "with a new payload" and who
did it:

```java
admin.by("kari").reviveWithPayload(Topics.ORDERS, 4711, fixedOrder);             // typed
admin.by("kari").reviveWithPayload(4711, "json", "{\"id\":4711,\"amount\":5}".getBytes(UTF_8)); // as it is stored
```

The second form is what `POST /varde/admin/dead-letters/{taskId}/revive-with-payload` (with `{"contentType": "json",
"payload": "..."}`) and the dashboard's **Edit & revive** use. If the node has a handler for the topic, the payload has to be
one that its codec can read, or the call fails and changes nothing.

### Check payloads before a deploy

`checkDecode(scope, selector)` tries to decode the payloads of tasks and changes nothing. It tells whether a release that
[changed a payload type](tasks.md#changing-a-payload-type) can read the tasks of the old one:

- `QUEUE`: those that wait or run. Check them before the deploy.
- `DEAD_LETTER`: check them before you revive many. **Check payloads** in the dashboard's bulk revive does the same.
- `OUTCOME`: check them before you replay finished tasks.

It uses the payload type and the codec that this node has for the topic. So a small program with the classes of the new release
can check the queue while the old release goes on. It needs no handlers and claims nothing:

```java
try (Varde varde = Varde.builder(dataSource).producerOnly().migrateSchema(false)
        .codecs(codecs).producerTopic(Topics.ORDERS).build()) {
    varde.start();
    TaskSelector next = TaskSelector.builder(Topics.ORDERS).limit(100).build();
    for (List<DecodeCheck> page; !(page = varde.admin().checkDecode(SelectorScope.QUEUE, next)).isEmpty();
            next = next.withAfterTaskId(page.getLast().taskId())) {
        page.stream().filter(task -> !task.decodes()).forEach(task -> log.warn("{}: {}", task.taskId(), task.error()));
    }
}
```

- Give the topic the name and the payload type that the handler of the new release has. A looser type, such as a JSON tree,
  reads what the handler can't. A name that doesn't exist yet becomes a new, empty topic, and nothing is found.
- If the release also brings a Varde version with new tables or columns, this stops with `VRD-E103`. Migrate the schema first:
  the old release [works with the new one](configuration.md#upgrading).
- A page is read into memory at once, so keep `limit` low if payloads are large.
- It doesn't see payloads that are not tasks yet: the `onComplete` of a batch that still runs, and those of schedules.
- You can also ask a node of the application itself, with `POST /varde/admin/topics/{topic}/decode-check` and
  `{"scope": "QUEUE", "afterTaskId": 0}`. Repeat it from the last `taskId` until the answer is empty. A node that doesn't know
  the topic answers with HTTP 409.
- **Starting an instance of the new application is already the first step of the deploy**, also as a
  [producer-only node](#producers-and-worker-pools): it migrates the schema, and with a higher
  [`settingsVersion`](tasks.md#options) it stores new topic options, which the old release follows from then on. They stay if you
  call the deploy off.

### Dead letters by cause, and reviving them slowly

Every dead letter records a normalized `error_signature` (`<rootCauseClass> @ <class.method>`, without line numbers so
rolling deploys keep one outage in one bucket). Group dead letters on a topic with
`admin.topic(Topics.ORDERS).deadLetterGroups(100)` and scope any `TaskSelector` to one bucket with
`.errorSignature(sig)`.

To avoid flooding downstream services during incident recovery, pass `ReviveOptions.atRate(50.0)` (or `atRate(50.0, 10)`)
to `admin.tasks(sel).revive(options)`. Revived copies are staggered into the future via `run_at` (with `SINGULAR` lane
order preserved); chain multi-page loops by passing `prev.nextRunAt()` to `options.withStartAt(...)`.

### Batches

`admin.batches()` has `list(runningOnly, beforeBatchId, limit)` for [batches](tasks.md#batches), newest first, and `get(id)`
for one with its counts. `cancel(id)` cancels the waiting members of a batch that has not completed, asks running ones to
stop, and makes sure its `onComplete` task never runs. A batch completes in the transaction that finishes its last
member; if a node dies between that and pushing `onComplete`, the housekeeper completes it about half a minute later. Maintenance
deletes batches that finished more than `batchRetention` (default 30 days) ago.

### Deleting a topic

`admin.topic("old-orders").delete()` removes the topic, its dead letters, its outcomes, its `dedupKey(key, window)` windows, its rate-limit
override and the cluster-wide rate-limit buckets kept for it. It throws `TopicInUseException` while this node
registers the topic, while another running node handles it, while tasks are queued, while a schedule targets it, while
a batch that has not completed would push its `onComplete` task to it, or while another topic names it in `onDeadLetter`.
If an open transaction is just creating such a batch, or pushing to the topic into a batch, the call waits until it ends.
Postgres does not know which nodes only push to a topic, so redeploy those without it first: a node that still pushes to
it creates it again.
Topic ids are never reused. Topics are meant for kinds of work, not per-tenant queues: each topic has its own workers,
which claim on their own. To share one topic's workers fairly between tenants, use
[`Ordering.FAIR`](tasks.md#fair-ordering) with the tenant as the fairness key.

The topic goes first and its finished tasks after it, in batches. If that is interrupted, the next node that starts and runs
tasks deletes the rest.

## Producers and worker pools

Every node of an application has the same handlers, but needn't run all of them. A web tier that only pushes tasks can leave
them to a worker deployment, and heavy topics can have nodes of their own, so that a burst of reports doesn't hold up mail.

| Deployment | Spring | `Varde.Builder` |
|---|---|---|
| Web tier: pushes, runs nothing | `varde.mode=producer-only` | `producerOnly()` |
| Workers for heavy topics | `varde.worker.include-topics=reports.*` | `includeTopics("reports.*")` |
| Workers for the rest | `varde.worker.exclude-topics=reports.*` | `excludeTopics("reports.*")` |

A pattern is a topic's name, where `*` stands for any characters, so `reports.*` matches every topic whose name starts with
`reports.`. Exclude wins over include. Each pattern must match a topic of the application, or the node refuses to start.

**A producer-only node** pushes tasks, creates and seals batches, and serves `VardeAdmin`, its endpoints and the dashboard. It
starts no workers, opens no `LISTEN` connection, writes no row in `varde.node` and does no housekeeping, so it costs the
database nothing while it doesn't push. It can't be given include or exclude topics. Its `health()` has `producerOnly`
and `nodeId` 0. It lists topics that [no node handles](monitoring.md#health) in `topicIssues`, but they don't make it `DEGRADED`: they are
for the nodes that run tasks, and a web tier that stopped taking requests would not help.

**Which node runs what:** `admin.cluster().nodes()` and the dashboard's Cluster page list the topics of each node that runs
tasks, and each node logs them when it starts, with those it leaves to others. When tasks wait on a topic that no node runs,
`diagnose()` reports `NO_HANDLER` (or `NO_NODE` if no node that runs tasks is up), and `explain()` says the same. Asked on a
node that doesn't run the topic, `explain()` says whether that is because the node is producer-only, has no handler for it,
or leaves it out with its include and exclude topics, and that one of the nodes that run it has to be asked about rate limits
and concurrency.
