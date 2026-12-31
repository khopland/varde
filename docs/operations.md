# Operations

## Something is wrong

Open **Diagnosis** in the [dashboard](#dashboard-varde-ui), or ask any node:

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
| `CLEANUP_BLOCKED` | A [transaction has been open](#long-transactions) for 5 minutes |
| `POOL_TOO_SMALL` | Within the last 5 minutes, a database call of the node had to wait a second or more for a connection from the pool, and Postgres does answer |
| `HEALTH_LIMIT` | All topics together have more tasks than [`maxTotalQueueSize`](#health) |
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
| `VRD-E201`–`VRD-E299` | Topic Options & Drift | `E201` topic options drift at same `settingsVersion`, `E202` unknown topic override, `E203` producer-only override, `E204` producer-only with globs, `E205` unmatched glob, `E206` `REPLACE` on non-replaceable topic |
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

`RateLimitAdmin.of(varde)` of `varde-ratelimit` changes [rate limits](tasks.md#rate-limits-varde-ratelimit) with `set` and
`clear`, and reads them with `get` and `list`. `set` needs a [`RateLimit`](tasks.md#rate-limits-varde-ratelimit) built with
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

- **The dashboard** gives the name of its [user](#who-may-do-what). It shows the history of a task in its panel, and that of a
  topic, or of all of them, on the Topics page.
- **`/varde/admin` and `/actuator/varde`** give the name of whoever is signed in to your application (the request's
  `Principal`). `GET /varde/admin/history` returns the history, for a `taskId` or a `topic` if you ask for one, `limit` at a time
  and older than `before`.
- `history().latest`, `ofTopic` and `ofTask` return the latest first. A topic's history stays when the topic is deleted. A
  revived or replayed task goes on under a new id, and both ids tell of it.

A call that changes nothing leaves nothing, and neither does what Varde does by itself, such as purging old outcomes. Schedules
and rate limits are not changed through `VardeAdmin`, so what the dashboard does to them is only in
[its log](#who-may-do-what). Actions are kept for `Varde.Builder.adminHistoryRetention` (`varde.admin-history-retention`,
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
one. The new task gets a new id and a new `idempotencyKey()`, and the history records the revive "with a new payload" and who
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
member; if a node dies between that and pushing `onComplete`, the housekeeper completes it within a minute. Maintenance
deletes batches that finished more than `batchRetention` (default 30 days) ago.

### Deleting a topic

`admin.topic("old-orders").delete()` removes the topic, its dead letters, its outcomes, its `dedupKey(key, window)` windows, its rate-limit
override and the cluster-wide rate-limit buckets kept for it. It throws `TopicInUseException` while this node
registers the topic, while another running node handles it, while tasks are queued, while a schedule targets it, or while
a batch that has not completed would push its `onComplete` task to it. Postgres does not know which nodes only push to a
topic, so redeploy those without it first: a node that still pushes to it creates it again.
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
and `nodeId` 0. It lists topics that [no node handles](#health) in `topicIssues`, but they don't make it `DEGRADED`: they are
for the nodes that run tasks, and a web tier that stopped taking requests would not help.

**Which node runs what:** `admin.cluster().nodes()` and the dashboard's Cluster page list the topics of each node that runs
tasks, and each node logs them when it starts, with those it leaves to others. When tasks wait on a topic that no node runs,
`diagnose()` reports `NO_HANDLER` (or `NO_NODE` if no node that runs tasks is up), and `explain()` says the same. Asked on a
node that doesn't run the topic, `explain()` says whether that is because the node is producer-only, has no handler for it,
or leaves it out with its include and exclude topics, and that one of the nodes that run it has to be asked about rate limits
and concurrency.

## What it costs on Kubernetes and Azure

Most of the bill is the database and pods that wait. The number of worker pods hardly matters to Postgres, as each task wakes one
of them. This is the CPU time that Postgres 17 used at 200 tasks a second that did nothing, pushed by 4 producer-only
nodes, on a laptop. Each number is the mean of two or three runs. Compare the columns with each other, not with your server:

| Workers | 0.4, ms per second | Before, ms per second | 99% started within, before |
|---|---|---|---|
| 1 | 390 | 330 | 17 ms, 9 ms |
| 24 | 330 | 870 | 7 ms, 460 ms |

With one worker it costs a little more than before, because Postgres now picks which node to wake.

**Tasks one by one, or several at once**

The calls that carry a task cost more than what they do for it. The CPU time of Postgres in ms per second, with 12 workers:

| 10 topics together get | 200 tasks per second | 1,500 tasks per second | Half started within |
|---|---|---|---|
| Tasks pushed one by one | 370 | 570 | 5 ms, 4 ms |
| The same with a [`batchWait`](tasks.md#options) of 100 ms | 340 | 290 | 15 ms, 23 ms |
| With a `batchWait` of 1 second | 200 | 270 | 205 ms, 22 ms |
| Pushed 10 at a time with `pushAll` | 180 | 380 | 10 ms, 4 ms |

So push together what you have together, and set `batchWait` on topics whose tasks can wait. The more tasks a topic gets, the
shorter it can be: it helps once a pushing node has a few tasks of the topic in that time.

**Pods**

- Run the web tier as [producer-only](#producers-and-worker-pools). Such a pod needs no connections besides those of your own pool.
- Let the number of workers follow the queue. [KEDA](https://keda.sh/docs/latest/scalers/postgresql/), an add-on of AKS, can
  ask Postgres itself:

  ```yaml
  triggers:
    - type: postgresql
      metadata:
        # Ready and running tasks, and delayed ones that are due. Stops counting at 1,000
        query: >-
          SELECT count(*) FROM (SELECT 1 FROM varde.run_queue
          WHERE stage < 2 OR (stage = 2 AND run_at <= now()) LIMIT 1000) q
        targetQueryValue: "50"   # tasks per pod
        connectionFromEnv: DATABASE_URL
  ```

  With `minReplicaCount: 0`, nothing runs while there is nothing to do. Keep one worker if you have
  [recurring schedules](tasks.md#recurring-schedules-varde-recurring), since no other node starts those, or if a task can't wait for a pod to start.
- Set `terminationGracePeriodSeconds` to more than `varde.shutdown-drain-timeout` (30 seconds, the same as the default of
  Kubernetes), so that a pod that scales away gives back its tasks. If the pod serves HTTP too, Spring Boot first waits up to
  `spring.lifecycle.timeout-per-shutdown-phase` for open requests, another 30 seconds: add that. Tasks of a pod that is killed wait for `varde.node-lease`.
- Workers can run on spot nodes if their handlers [may run twice](guarantees.md#running-more-than-once), which they should anyway.
- A [native image](configuration.md#native-images) starts faster and needs less memory, which counts when pods come and go.

**Azure Database for PostgreSQL**

- With high availability the standby is [billed like the primary](https://learn.microsoft.com/azure/reliability/reliability-postgresql-flexible-server),
  so a size smaller saves twice. [Reserved capacity](https://learn.microsoft.com/azure/postgresql/configure-maintain/how-to-cost-optimization)
  is up to 40% cheaper for one year and 60% for three. Reserve after you have found the size.
- Connections cost memory. The built-in [PgBouncer](https://learn.microsoft.com/azure/postgresql/connectivity/concepts-pgbouncer) shares
  them between pods, but not on the Burstable tier. Connect to port 6432, set the server parameter
  `pgbouncer.max_prepared_statements` to 256, because Azure turns it off by default, and point `varde.listen-url` at port 5432.
  Without `listen-url`, no pod hears of new tasks, and [each polls 4 times a second](configuration.md#jdbc-settings).
- WAL is written to disk, copied to the standby and kept with the backups. Retaining succeeded tasks
  [adds to it](#high-volume-retention-and-maintenance), and large payloads do most of all: store the document in Blob Storage and
  push its name. `synchronousCommit(false)` on a topic [saves waiting for the disk](tasks.md#options), not WAL.

## Dashboard (`varde-ui`)

With `varde-ui` on the classpath in a Spring Boot web application, the dashboard mounts inside your own server at `/varde`
(`varde.ui.path`). It auto-enables in `dev` mode when `spring-boot-devtools` is on the classpath — which Spring Boot strips
from packaged production JARs — and stays off otherwise unless you set `varde.ui.enabled=true`. It shows
[what is wrong](#something-is-wrong), topics, tasks and their lineage, batches, schedules, nodes and
indexes, and how far running tasks have come ([`reportProgress`](tasks.md#timeouts-and-progress)). You can revive, discard,
cancel, run, suspend and resume tasks, one at a time or in bulk, edit a dead letter's payload and revive it, check whether
dead letters' payloads still decode, pause topics and schedules, run a schedule now, cancel batches, set rate limits,
change the concurrency and delete retired topics.

In `dev` mode (local development, or test environments with `varde.ui.enabled=true` and `varde.ui.mode=dev`), anonymous
operator access is enabled so you can inspect and act on tasks immediately. In production (`varde.ui.mode=protected`, the
default whenever DevTools is absent), the dashboard is **fail-closed**: it refuses to start unless you provide a
`VardeUiUserResolver` bean or have Spring Security on the classpath.

A request is given up with HTTP 503 after 30 seconds (`requestTimeout` on the builder, `varde.ui.request-timeout`), and
each of its queries after 5 or 10. At most 8 requests run at once (`maxConcurrentRequests`,
`varde.ui.max-concurrent-requests`). Every `POST` requires the `X-Varde-Csrf` header, validates `Origin` and
`Sec-Fetch-Site` on embedded MVC mounts, and forwards Spring Security's CSRF token (from injected `<meta name="_csrf">`
/ `<meta name="_csrf_header">` tags or an `XSRF-TOKEN` cookie). Browsers send `Sec-Fetch-Site` only over HTTPS and to
`localhost`. Over plain HTTP behind a proxy that changes the `Host` header, let the proxy send `X-Forwarded-Host` and set
`server.forward-headers-strategy=framework`, or every `POST` gets 403 `forbidden_origin`.
An action that timed out may still have taken effect, so look before you repeat it. Lists are cut off at a fixed length, and
outcomes are read at most 31 days back from where the request starts.

**Non-web / standalone server:** In Spring Boot applications without Spring MVC (or with `varde.ui.standalone=true`), or
without Spring at all, `VardeUiServer` runs on its own JDK virtual-thread HTTP server (`127.0.0.1:8085`). It validates
`Host` and `Origin` on every request, refuses non-loopback addresses without `users(...)` or `authorizer(...)`, and needs
`allowedHosts` (`varde.ui.allowed-hosts`) behind a proxy or on `0.0.0.0` / `::`. To also limit how long a client may take to
send its request on the standalone server, start the JVM with `-Dsun.net.httpserver.maxReqTime=10` (seconds).

**Any other HTTP framework (Ktor, Javalin, Jakarta Servlet, Helidon, Quarkus, etc.):** Build a transport-agnostic `VardeUi`
with `VardeUi.builder(varde, dataSource).basePath("/varde").build()`, pass requests through your framework's own auth
middleware, and call `vardeUi.handle(new UiRequest(...))` with the resolved `UiUser`.

### Who may do what

Varde does not ship its own login system or static bearer tokens. Instead, the embedded dashboard runs inside your
application's HTTP stack so your existing authentication and authorization package (Spring Security, OIDC/OAuth2, Apache
Shiro, Pac4j, custom JWT/session filters, or a reverse proxy) protects `/varde/**`, and a `UiUser` tells Varde what each
signed-in person may do:

- `UiUser.operator(name)`: may change things and see payloads.
- `UiUser.viewer(name)`: read-only, and payloads are hidden (identifiers, headers and errors are still shown, so keep
  personal data out of those).
- `null`: API requests are refused with HTTP 403.

In Spring Boot, register a `VardeUiUserResolver` bean to bridge any auth library into `UiUser`:

```java
@Bean
VardeUiUserResolver vardeUiUsers() {
    return request -> {
        Principal user = request.getUserPrincipal();
        if (user == null) return null;
        return request.isUserInRole("VARDE_ADMIN")
            ? UiUser.operator(user.getName())
            : UiUser.viewer(user.getName());
    };
}
```

With Spring Security on the classpath and no custom `VardeUiUserResolver` bean, Varde uses `request.getUserPrincipal()` by
default: authenticated users get viewer access, or operator access if one of `varde.ui.operator-roles` matches
`request.isUserInRole(role)`. Make sure your `SecurityFilterChain` requires authentication for `/varde/**`.

For the standalone `VardeUiServer` (non-web apps or `varde.ui.standalone=true`), configure `VardeUiConfigurer` to read the
identity added by a proxy in front (and make sure the port is only reachable through that proxy):

```java
@Bean
VardeUiConfigurer dashboardUsers() {
    return builder -> builder.users(request -> {
        String name = request.getRequestHeaders().getFirst("X-Forwarded-User");
        return name == null ? null : ADMINS.contains(name) ? UiUser.operator(name) : UiUser.viewer(name);
    });
}
```

Every change is logged at `INFO` by `io.github.khopland.varde.ui.changes`, with who made it, what they asked for and how it
went: `anna did /api/topics/mail/pause?reason=outage: 200 {"paused":true}`. An export of a task is logged there too, as it
can take the payload along: `anna exported task 42: 200`. What they do to tasks, topics and batches is also in
the [history](#who-did-what), in the database.

## HTTP endpoints

With the Spring starter:

- `/actuator/varde` is an Actuator endpoint with an overview (`schema`, `mode`, `health`, aggregated `totals`, `topics`,
  `nodes`, `snapshots`, `rateLimits`, `concurrencies`, plus optional `ui` and `schedules`
  sections), per-topic details at `/actuator/varde/{topic}` (`404` for unknown topics; dead letters are returned as
  `RedactedTask` entries without payloads, headers, or error messages, and so is the preview of `dry-run`), and simple
  topic actions. Expose it like any other.
- `/actuator/info` includes a zero-DB-query `varde` section (`version`, `schema`, `mode`, `running`, `healthy`,
  registered `topics`, and active `modules`), controlled by `management.info.varde.enabled`.
- When `varde-ui` is enabled, Varde logs a single clickable `Varde UI available at http://...` line on
  `ApplicationReadyEvent` with the actual bound port.
- `varde.admin.enabled=true` mounts `/varde/admin` in your own Spring MVC application. It has no security of its own, so
  cover the path with yours. `varde.admin.path` moves it, and `varde.admin.query-timeout` (default `10s`) bounds each of its
  queries. See [Admin HTTP API](admin-api.md) for the full endpoint reference and
  [admin-openapi.yaml](admin-openapi.yaml) for the OpenAPI 3.1 specification.
  - It answers an unknown task with `404 Not Found`, bad input with `400 Bad Request`, and an action that does not apply now
    with `409 Conflict`.
  - The actions under `/varde/admin/topics/{topic}` that change tasks take either `taskIds` or filters (`identifier`,
    `headers`, `createdAfter`, `createdBefore`, `limit`). With `taskIds` they touch only those, so an empty list changes
    nothing. Without it they touch what matches the filters, at most 100 tasks unless `limit` says otherwise.
  - `POST /varde/admin/topics/{topic}/dead-letters/discard` accepts optional `reason` and `discardedBy` fields, stored on
    the discarded outcome and returned by `GET /varde/admin/tasks/{taskId}`.
  - `GET`, `PUT`, and `DELETE /varde/admin/rate-limits/{topic}` support HTTP `ETag`, `If-Match`, and `If-None-Match`
    headers for optimistic concurrency (`304 Not Modified` on `GET`, `412 Precondition Failed` on write mismatch). The
    existing `expectedRevision` field continues to return `409 Conflict` when used without precondition headers. An
    `expectedRevision` of `0` creates the override only if none exists, so of two concurrent creates one gets the `409`.
  - `GET /varde/admin/history` (`taskId` or `topic`, `before`, `limit`) tells [who did what](#who-did-what).
  - `GET /varde/admin/batches` (`running`, `before`, `limit`), `GET /varde/admin/batches/{id}` and
    `POST /varde/admin/batches/{id}/cancel` list, show and cancel batches.

## Logging

A node logs what it runs once it has started, so a topic that is missing or set up another way is easy to see:

```
Varde 0.4.0 is running as node 1483920577 (shop-1) in schema "varde"
  mail          FIFO      16 at once       5 attempts        2 dead letters
  stock-levels  SINGULAR  4 batches of 10  1 attempt         paused
  web-hooks     FIFO      2 at once        retries for 12 h
  Not handled here: invoices
```

You also get a line for every failure, without an observer or a `catch` of your own. A failed attempt is a warning, and a
task that gives up is an error with its stack trace:

```
WARN  mail "order-7" failed, attempt 1 of 5, again in 1.2 s: java.net.ConnectException: Connection refused, at com.shop.Mail.send(Mail.java:31)
ERROR mail "order-7" gave up after attempt 5 of 5. It is now a dead letter, task 824
```

When many tasks of a topic fail with the same exception in the same place, as in an outage, a node logs ten of them and then
only how many more there were, once a minute.

These lines contain the task's identifier and the exception's message. They have a logger of their own,
`io.github.khopland.varde.failures`. Set it to `error` to leave out the attempts, or to `off` if you log failures yourself.

### Tasks that nothing handles

Tasks can wait on a topic that no running node has a handler for, usually because the
handler was renamed. A node warns about that when it starts and while it runs, and `health()` reports it once the first of
the tasks has waited for a minute. Keep the old topic name in `TopicRef`, start a node that has the handler, or
delete the topic. A paused topic is left out.

## Health

`varde.health()` and the Actuator health indicator report:

- **`UP`**: running, with a valid lease.
- **`DEGRADED`**: working, but topic settings differ from the stored ones, database operations are saturated, the queue
  is over `maxTotalQueueSize`, or tasks have waited for a minute on a topic that no running node handles
  (`IssueKind.NO_HANDLER`; not on a [producer-only node](#producers-and-worker-pools), which only lists them). The last two
  are in `topicIssues`. Actuator shows `UP` with `degraded: true` and any `topicIssues`, and `producerOnly: true` on a
  producer-only node.
- **`DOWN`**: not running, the last heartbeat failed, or the node is fenced because it couldn't renew its lease.

A node that is `DOWN` because it lost its database gets well by itself. Once a heartbeat gets through, it renews its lease,
or joins under a new node id if other nodes have taken over its tasks. It then interrupts the handlers that still run those
tasks, and their results aren't committed. So a liveness probe should not include Varde: a restart only makes the outage
longer. `varde.node.rejoins` and `VardeObserver.onRejoin` tell how often it happened. HikariCP waits up to 5
seconds between its attempts to connect once an outage has lasted a while, so it may take that long before work goes on.

To be told when the whole queue grows too long, set `Varde.Builder.maxTotalQueueSize(...)` (or
`varde.health.max-total-queue-size`). Above it, `topicIssues` has a `TOTAL_QUEUE_SIZE` for topic `"*"`, which counts tasks
that are ready, active, scheduled or suspended. For a limit per topic, such as on failures or on how long tasks wait, use
[alerts on the metrics](#metrics-and-tracing-varde-micrometer).

### "No virtual thread could run"

This warning means that tasks stood still for a while, usually a second or two, and that they run again. Two things cause it:

- **Interrupted handlers.** When a thread is interrupted while it gives a connection back, HikariCP can keep its CPU busy until
  another thread has run. With one or two CPUs, that can stop all virtual threads, and Varde then ends it. Timeouts, cancelled
  tasks and a forced shutdown interrupt handlers.
- **Handlers that compute for long** without waiting for anything, on all CPUs at once.

One such warning now and then does no harm. If you see many, find out why handlers are interrupted or what they compute, or
give the node more CPUs.

Varde watches only the pool that it uses itself. A second HikariCP pool that your handlers use can cause the same, and Varde
can't end that.

## Metrics and tracing (`varde-micrometer`)

With Spring, add `varde-micrometer` next to the starter and Micrometer, and these are registered for you. Without Spring:

```java
Varde varde = Varde.builder(ds).observer(new MicrometerVardeObserver(registry)).build();
VardeQueueMetrics queueMetrics = VardeQueueMetrics.builder(varde)
    .refreshInterval(Duration.ofSeconds(10))
    .queryTimeout(Duration.ofSeconds(5))
    .backoffFactor(2.0)
    .maxRefreshInterval(Duration.ofMinutes(5))
    .build();
queueMetrics.bindTo(registry);
// close queueMetrics on shutdown to stop its background refresh thread
```

`VardeQueueMetrics` refreshes on a daemon background thread and serves scrapes from the cached snapshot, so slow queue
queries cannot stall `/actuator/prometheus`. When a refresh runs slow or fails, the delay backs off automatically up to
`maxRefreshInterval` and resets once a refresh succeeds. The sizes of indexes change slowly
and are read every 5 minutes (`indexRefreshInterval`; `0` turns them off). The ages of the oldest tasks are measured against the database's clock when
the snapshot was taken, not the JVM's. Under Spring, the `varde.metrics.*` properties set all of this.

The queue is the same whichever node asks, so under Spring one node does (`leaderOnly(true)` on the builder): the one that does
the housekeeping. The gauges of the others are `NaN`. Use `max` to sum up the nodes, which passes over those: `sum` and `avg` don't.
When no node runs tasks, all producer-only nodes ask, within a minute, so that you still see the queue grow. For a
monitoring system that can't handle `NaN`, set `varde.metrics.queue-gauges-leader-only=false`.

For recurring schedules, pass `new MicrometerSchedulerObserver(registry)` to `VardeScheduler`. For rate limits, bind
`new VardeRateLimitMetrics(rateLimits)` to `registry`.

| Meter | Watch it for |
|---|---|
| `varde.queue.oldest.ready.seconds` | Backlog: how long the oldest ready task has waited |
| `varde.queue.oldest.failing.seconds`, `varde.queue.failing` | Tasks that keep failing. Dead letters are in `varde.queue.tasks` with `state=dead_letter` |
| `varde.queue.tasks` | Queue depth |
| `varde.queue.wait`, `varde.task.duration` | Time from push to start, and handler time |
| `varde.task.commit.duration` | Time of the transaction that saved the outcome, with what `task.onCommit` hooks do in it. Tasks that commit together each count the whole time. An attempt whose hook failed counts only the transaction that saved the failure, and one that lost its task counts nothing. With `task.complete()`, the commit of your own transaction is not in it |
| `varde.tasks.pushed`, `varde.tasks.claimed`, `varde.tasks.handled` | Throughput and outcomes |
| `varde.pipeline.step.duration` | Time of each step of a [pipeline](pipelines.md) |
| `varde.housekeep.promoted`, `varde.housekeep.requeued`, `varde.housekeep.expired_ttl` | Delayed tasks that came due, tasks taken back from lost nodes, and tasks that expired |
| `varde.heartbeat.duration` | Heartbeats, tagged `alive=false` when one failed |
| `varde.node.rejoins` | How often a node lost its lease and came back under a new id: long outages, long pauses or a starved pool |
| `varde.index.bloat.ratio`, `varde.index.size.bytes` | Index health |
| `varde.recurring.fires`, `varde.recurring.fire.duration`, `varde.recurring.fire.failures` | Recurring schedule fires, latency, and failures |
| `varde.rate_limit.*` | Claims that a rate limit put off, and its permits |
| `varde.concurrency.*` | Per-topic adaptive concurrency limit, in-flight permits, state, and backpressure/defer counters (`varde-concurrency`) |
| `varde.pool.backpressure.*` | DB pool shedding state, sampled utilization, shedding transitions, and deferred/throttled claims (`varde-concurrency`) |

[monitoring/grafana-dashboard.json](../monitoring/grafana-dashboard.json) is a Grafana dashboard of these meters, and
[monitoring/prometheus-alerts.yml](../monitoring/prometheus-alerts.yml) has alerts for a backlog, tasks that keep
failing, new dead letters, failing schedules, and nodes that lose the database. Both are for Prometheus.
Import the first in Grafana, add the second to `rule_files`, and set the limits to what your topics promise. The dashboard
shows average times. For percentiles, turn histograms on for `varde.queue.wait` and `varde.task.duration`; with Spring that is
`management.metrics.distribution.percentiles-histogram.varde.queue.wait=true`.

More than one node may report the whole queue, so take the highest value of a gauge over the nodes in queries of your own, and
not the sum. The dashboard counts a topic once, also when several applications use the same queue. If they have databases of their
own and topics with the same names, choose one application at a time.

`ObservationVardeObserver` carries a trace from the push to the handler. Its spans are called `push orders` and
`process orders`, and have the `messaging.*` attributes that OpenTelemetry has for queues.

An observer of your own can't disturb what it observes: what it throws is logged at debug level and otherwise ignored.

`Varde.close()` can be followed by `start()`, and so can a Spring context's `stop()`, such as when CRaC takes a checkpoint: the
node then starts again under a new id, with its schedules and dashboard.

## Indexes

Varde does not rebuild its indexes. After a large backlog has drained, those on `varde.run_queue` keep their size until
Postgres reuses the space, which costs disk but hardly any speed. If `varde.index.bloat.ratio` stays high and you want
the disk back, run `REINDEX TABLE CONCURRENTLY varde.run_queue` when little else is going on.

## High-volume retention and maintenance

`varde.task_outcome` is a single unpartitioned table that stores retained finished tasks, dead letters, and active
`dedupKey` windows. By default, `Retention.succeeded()` is `Duration.ZERO` (not recorded): succeeded tasks are deleted
from `varde.run_queue` when they finish and never touch `task_outcome`. Non-success outcomes (`filtered`, `cancelled`,
`expired`, `discarded`) are kept for 7 days and dead letters until revived or discarded.

### Enabling `succeeded` retention at high throughput

When `succeeded` retention is non-zero on a high-throughput topic, every completed task incurs:

- An `INSERT` into `varde.task_outcome` (including its payload) and index updates on `task_outcome_pkey` and
  `task_outcome_topic_idx`.
- A later `DELETE` when the retention window expires. `Housekeeper` runs a sweep roughly every 30 seconds and deletes
  expired rows in batches of 5,000 per transaction using `FOR UPDATE SKIP LOCKED` on `ctid`.
- WAL for both the insert and the delete (plus full-page writes on touched pages) and autovacuum work on `task_outcome`
  and its indexes.

If a burst of retained tasks expires together, or if you shorten a topic's retention window, batch deletes can leave
empty space in the table heap and B-tree index bloat until Postgres reuses those pages or you rebuild them. Keep
`succeeded` at `0` on high-volume topics unless you specifically need `replay()` or outcome history; if you need
long-term audit history at high throughput, write to your own partitioned table or event stream from `task.onCommit(...)`.

### Monitoring bloat

- **Programmatic:** call `varde.admin().cluster().indexStats()` (`ClusterAdmin.indexStats()`), which returns
  `IndexStats(name, sizeBytes, estimatedBloat, valid)` for every index in Varde's schema.
- **Metrics:** alert or graph `varde.index.bloat.ratio` and `varde.index.size.bytes` from `varde-micrometer`.
- **Dashboard:** inspect the **Cluster** page (indexes) and the **Diagnosis** page, which also flags
  [long transactions](#long-transactions) that prevent autovacuum from reclaiming dead tuples.

### Online maintenance (`REINDEX INDEX CONCURRENTLY` and `pg_repack`)

Varde's runtime queries, admin calls, and housekeeping only acquire standard DML and row locks (`AccessShare`,
`RowShare`, `RowExclusive`)—never table-level exclusive locks or runtime DDL. Concurrent index rebuilds are therefore
safe while workers are active:

```sql
REINDEX INDEX CONCURRENTLY varde.task_outcome_topic_idx;
REINDEX TABLE CONCURRENTLY varde.task_outcome;
```

`REINDEX ... CONCURRENTLY` takes a `SHARE UPDATE EXCLUSIVE` lock and waits for active transactions to finish between
phases, so run it when no long transactions are open and preferably during off-peak hours to reduce I/O and WAL load.
Check `ClusterAdmin.indexStats()` afterwards (`valid == true`), as an interrupted concurrent reindex can leave an
invalid `_ccnew` index behind that should be dropped.

`REINDEX` only shrinks indexes; to reclaim bloated table heap pages as well without blocking queue traffic, use
`pg_repack`. `varde.task_outcome` has a `PRIMARY KEY` on `task_id`, which satisfies `pg_repack`'s requirement:

```bash
pg_repack --table varde.task_outcome
```

(Replace `varde` with your configured `varde.schema` if you use a custom schema.)

## Long transactions

A transaction that stays open keeps vacuum from removing the rows of tasks that finished after it began, whatever it does and
whichever tables it uses. A forgotten session in a SQL client is enough, and so is a long report, a dump, or a replica with
`hot_standby_feedback`. Varde goes on, but claims have to pass those rows, so tasks start later the longer it lasts. In a
[benchmark](benchmarks.md#recorded-results) with 1,000 tasks a second, 30% of them `SINGULAR`, 99% started within 0.02 seconds
before, 0.3 seconds after the transaction had been open for 5 minutes, and 2 seconds after 12 minutes. When it ended, all was as
before within half a minute.

How much it matters depends on the topic:

- `FIFO` topics hardly notice, since a claim goes on where the last one stopped.
- `SINGULAR` and `FAIR` topics notice more the fewer keys share the work, because a claim passes all finished tasks of each key it
  takes. With 1,000 `SINGULAR` tasks a second over 50,000 keys, half of them started within 0.03 seconds after 10 minutes. Over
  1,000 keys, that was 0.04 seconds after 5 minutes and 0.5 seconds after 8. Just before 10 minutes the queue began to fall
  behind, and a minute later tasks waited for more than half a minute. It caught up within 10 seconds of the transaction's end.
- Once claims on such a topic are slow, most of them leave out what is older than the oldest task that was waiting. A retry
  that becomes due, or a task whose push commits late, may then start a second or more later than usual. The order within a key
  stays as it is.

[`diagnose`](#something-is-wrong) and the dashboard's Diagnosis page list such transactions once they are 5 minutes old, with how to
end them. This finds the oldest ones by hand:

```sql
SELECT pid, usename, application_name, datname, state, now() - xact_start AS open_for, left(query, 80) AS query
FROM pg_stat_activity
WHERE (backend_xid IS NOT NULL OR backend_xmin IS NOT NULL) AND pid <> pg_backend_pid()
ORDER BY xact_start
LIMIT 5;
```

A transaction that has written something counts in any database of the server, and one that only reads in Varde's own. Two other
things hold back vacuum too, and `diagnose` knows them: a prepared transaction that nobody finished (`pg_prepared_xacts`), and the
replication slot of a standby with `hot_standby_feedback` (`xmin` in `pg_replication_slots`), even if the standby is gone.

To prevent them, set `idle_in_transaction_session_timeout` for your applications' and your own users, and on Postgres 17 or
later `transaction_timeout`. Run long reports on a replica without `hot_standby_feedback`.

## Looking with SQL

`varde.task_view` has one row per task, wherever it is stored:

```sql
SELECT id, identifier, state, failures, last_error
FROM varde.task_view
WHERE topic = 'orders' AND state IN ('dead_letter', 'scheduled')
ORDER BY id DESC
LIMIT 50;
```

`state` is `ready`, `active`, `scheduled`, `suspended`, `dead_letter`, `succeeded`, `cancelled`, `expired`, `discarded` or
`filtered`. For tasks that finished as succeeded, `last_error` holds the text from `Decision.success(detail)`. For
discarded dead letters, `discard_reason` and `discarded_by` hold the audit metadata when supplied.
