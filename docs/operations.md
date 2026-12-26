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
| `GATE` | They wait for a rate limit, a circuit breaker or another claim gate |
| `BACKLOG` | Nothing blocks them: more tasks come in than are handled |
| `FAILING` | 10 tasks of a topic or more have failed and wait for another attempt |
| `CLEANUP_BLOCKED` | A [transaction has been open](#long-transactions) for 5 minutes |
| `POOL_TOO_SMALL` | Within the last 5 minutes, a database call of the node had to wait a second or more for a connection from the pool, and Postgres does answer |
| `HEALTH_LIMIT` | A topic exceeds its [`TopicHealthPolicy`](#health), or all of them `maxTotalQueueSize` |
| `SETTINGS_DIFFER` | The node's topic options are not the stored ones |
| `NO_NOTIFICATIONS` | The node doesn't hear when others push, and only polls |
| `NOT_CHECKED` | Something could not be checked, and why |

Connections, notifications, claim gates and settings are those of the node you ask. A cause that is not listed there may be on
another node.

Postgres hides what the sessions of other users do from an ordinary user. If there are any, `diagnose` says so with
`NOT_CHECKED`, and lists a transaction of theirs only once 500,000 others have begun after it. To let it see how long they have
been open, run `GRANT pg_read_all_stats TO <Varde's user>`.

It reads the first 1,000 waiting tasks of each topic. That took 8 ms with 200,000 tasks in 20 topics, and takes up to
10 seconds if the database hardly answers, or 3 more if the pool is used up as well. Feeds, schedules and workflow runs have pages of their own.

### Diagnostic codes

Startup errors (`VardeSetupException`), runtime errors (`UnreadablePayloadException`, `CodeChangedException`, `CheckpointException`),
`VardeHealth`, and `Diagnosis.Finding` attach a structured `Diagnostic` with a stable code, side-by-side comparisons, and
copy-pasteable fixes. Spring Boot's `VardeSetupFailureAnalyzer` renders ANSI colors when `spring.output.ansi.enabled` is active
and plain text in logs.

| Range | Subsystem | Examples |
|---|---|---|
| `VRD-E101`–`VRD-E199` | Database, Postgres & Schema | `E101` DB unreachable, `E102` Postgres < 15, `E103` missing schema scripts, `E104` schema newer than app, `E105` pre-0.3 schema, `E106` missing DB privileges |
| `VRD-E201`–`VRD-E299` | Topic Options & Drift | `E201` topic options drift at same `settingsVersion`, `E202` unknown topic override, `E203` producer-only override, `E204` producer-only with globs, `E205` unmatched glob, `E206` `REPLACE` on non-replaceable topic |
| `VRD-E301`–`VRD-E399` | Registration & Spring | `E301` duplicate topic registration, `E302` lambda without topic spec, `E303` invalid `TopicSpec`, `E304` `@VardeTask`/`@VardeScheduled` signature mismatch, `E305` `@VardeWorkflow` signature mismatch, `E306` `@Transactional` on `@VardeWorkflow`, `E307` late bean registration, `E308` missing `varde-recurring` |
| `VRD-E401`–`VRD-E499` | Codecs & Payloads | `E401` no `PayloadCodec` registered, `E402` unreadable payload, `E403` payload exceeds `maxPayloadBytes` |
| `VRD-E501`–`VRD-E599` | Transactions | `E501` active transaction bound to a different `DataSource` |
| `VRD-E601`–`VRD-E699` | Workflows & Replay | `E601` non-deterministic replay (`STUCK`), `E602` generic step return missing `TypeRef`, `E603` `TypeRef` read mismatch, `E604` `Flow` misuse, `E605` misplaced `compensate()` |
| `VRD-W101`–`VRD-W599` | Runtime Health & Diagnosis | `W101` cleanup blocked, `W201` rolling-deploy topic drift, `W202` no node handles topic, `W501` `maxDbInFlight > maximumPoolSize`, `W502` connection pool waits, `W503` `LISTEN` notifications deaf |

## `VardeAdmin`

`varde.admin()` does everything an operator needs. `admin.tasks(...)` picks tasks to act on, `admin.topic(...)` picks a topic,
`admin.batches()` has the batches, `admin.cluster()` what can be read about every topic and node, and `admin` itself the rest.
Actions that make work runnable wake workers on every node, even when you call them from a service that doesn't process the
topic.

```java
VardeAdmin admin = varde.admin();
admin.topic(OrdersHandler.class).pause("the ERP is down", "kari");
admin.tasks(4711, 4712).cancel();
```

| Need | Methods |
|---|---|
| **Some tasks:** `admin.tasks(ids...)`, `admin.tasks(selector)` | |
| Run them | `revive` (dead letters), `runNow` (delayed ones), `resume` (suspended ones) |
| Hold or move them | `suspend`, `reschedule`, `reprioritize` (not on `SINGULAR` topics) |
| Remove them | `cancel`, `discard` (dead letters, with an optional reason and name) |
| **A topic:** `admin.topic(OrdersHandler.class)`, `admin.topic("orders")` | |
| Look at it | `stats`, `queuedTasks`, `activeTasks`, `deadLetters`, `recentOutcomes`, `outcomes`, `outcomeCounts` |
| Hold it, on every node | `pause`, `resume`, `setRateLimit`, `clearRateLimit`, `rateLimit` |
| Run more or fewer at once | [`setConcurrency`, `clearConcurrency`, `concurrency`](#change-the-concurrency) |
| Change it | `tasks(ids...)`, which ignores ids of other topics, `pushRaw`, `delete` |
| **Batches:** `admin.batches()` | `list`, `get`, `cancel` |
| **Every topic and node:** `admin.cluster()` | `topics`, `nodes`, `queueSnapshots`, `outcomeCounts`, `rateLimits`, `concurrencies`, `indexStats` |
| **Everything else:** `admin` | |
| Find out what is wrong | [`diagnose`](#something-is-wrong) |
| Find out why a task does not run | `explain` |
| Find a task | `find`, `searchByIdentifier`, `lineage` (its parents and children), `attemptErrors` (its latest 20 errors; from the second on, or once it is a dead letter, the last one has its stack trace, and its [log lines](#log-lines-of-a-failed-attempt) if you keep them), `resolveTaskId` |
| Run one again | `replay` (a finished task), [`reviveWithPayload`](#fix-a-dead-letters-payload) (a dead letter, with another payload) |
| Try a bulk action first | `count`, `preview`, `query`, [`checkDecode`](#fix-a-dead-letters-payload) (do dead letters' payloads still decode?) |
| Find out who did what | [`history`](#who-did-what), and `by` to say who you are |

`replay(taskId)` pushes a finished task again from its retained outcome; `replay(taskId, completedAt)` does so only if
that outcome finished at that time.

`cancel` finishes waiting tasks as `CANCELLED` and asks running ones to stop (`task.isCancelRequested()`).
`setRateLimit` needs a [`RateLimit`](tasks.md#rate-limits-circuit-breakers-and-priority-pools-varde-resilience) built with
`syncFromDatabase()`. Setting or clearing a limit wakes workers that the old limit held back on every node.

### Change the concurrency

```java
admin.topic("orders").setConcurrency(40, null); // up to 40 at once on each node
admin.topic("orders").setConcurrency(null, 60); // about 60 on all nodes together
admin.topic("orders").clearConcurrency();       // back to what the code says
```

This changes a topic's [`concurrency` and `clusterConcurrency`](tasks.md#options) without a deploy. Running nodes follow with
their next heartbeat, within `heartbeatInterval` (5 seconds), and log it. Nodes that start later follow it too, until you clear
it, so put a value that should last in the code as well.

- Each call replaces both values. One that is `null` is the one in the code again.
- When you lower it, tasks that run are left to finish, and new ones start once fewer run than the new limit.
- When you raise it, new ones start at once, also next to a handler that takes long.
- For batch handlers and pipelines it counts batches.
- To run nothing at all, `pause` the topic. The lowest value here is 1.
- A higher value can run out of database connections if the handlers use them; see
  [choosing `concurrency`](tasks.md#options).

The same is on the dashboard's Topics page, in `/varde/admin/concurrency/{topic}` (`GET`, `PUT` with `perNode` and `cluster`,
`DELETE`), and in `/actuator/varde/{topic}` as the actions `concurrency` and `clear-concurrency`.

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

`by` also fills in who paused a topic, discarded a task or set a rate limit when that call has no name of its own. Without `by`,
the history has the name given with such a call, or none.

- **The dashboard** gives the name of its [user](#who-may-do-what). It shows the history of a task in its panel, and that of a
  topic, or of all of them, on the Topics page.
- **`/varde/admin` and `/actuator/varde`** give the name of whoever is signed in to your application (the request's
  `Principal`). `GET /varde/admin/history` returns the history, for a `taskId` or a `topic` if you ask for one, `limit` at a time
  and older than `before`.
- `history().latest`, `ofTopic` and `ofTask` return the latest first. A topic's history stays when the topic is deleted. A
  revived or replayed task goes on under a new id, and both ids tell of it.

A call that changes nothing leaves nothing, and neither does what Varde does by itself, such as reviving dead letters
automatically. Feeds have [their own history](feeds.md#operating-feeds), and pausing or running a schedule or changing a workflow run is only in the
[dashboard's log](#who-may-do-what). Actions are kept for `Varde.Builder.adminHistoryRetention` (`varde.admin-history-retention`,
30 days). With zero, none are written.

### Bulk actions

Pass task ids, or a `VardeAdmin.Selector`: one topic, optional filters (identifier, state, time ranges, error text, headers,
outcome) and a `limit` of at most 10,000. One call is one statement. It skips rows that others have locked and returns how
many it changed, so loop until it returns 0:

```java
// A bad deploy dead-lettered 50k tasks with the same error
Selector failed = Selector.builder(OrdersHandler.class).errorContains("NoSuchMethodError").limit(1_000).build();
while (admin.tasks(failed).revive() > 0) { }

// A downstream outage: push the topic's queued tasks out by 30 minutes (compute the time once)
Instant runAt = Instant.now().plus(Duration.ofMinutes(30));
Selector queued = Selector.builder(OrdersHandler.class).limit(1_000).build();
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
admin.by("kari").reviveWithPayload(OrdersHandler.class, 4711, fixedOrder);             // typed
admin.by("kari").reviveWithPayload(4711, "json", "{\"id\":4711,\"amount\":5}".getBytes(UTF_8)); // as it is stored
```

The second form is what `POST /varde/admin/dead-letters/{taskId}/revive-with-payload` (with `{"contentType": "json",
"payload": "..."}`) and the dashboard's **Edit & revive** use. If the node runs the topic's handler, the payload has to be one
that its codec can read, or the call fails and changes nothing.

If the topic has [upcasters](tasks.md#changing-a-payload-type), the content type says which version the payload is: `json;v=3`.
Plain `json` is version 1. The dashboard keeps the one that the dead letter has.

Before reviving many dead letters, for example after a deploy that changed a payload type, check which of them their handler can
still read. `checkDecode(selector)` decodes their payloads with the codec of this node's handler and changes nothing.
`POST /varde/admin/topics/{topic}/dead-letters/decode-check` does the same, and so does **Check payloads** in the dashboard's
bulk revive. It needs a node that runs the topic's handler: elsewhere it fails, with HTTP 409.

### Dead-letter grouping, bulk JSON patch & rate-limited revive

Every dead letter records a normalized `error_signature` (`<rootCauseClass> @ <class.method>`, without line numbers so
rolling deploys keep one outage in one bucket). Group dead letters on a topic with
`admin.topic(OrdersHandler.class).deadLetterGroups(100)` and scope any `Selector` to one bucket with
`.errorSignature(sig)`.

To repair a schema mismatch across many dead letters at once, preview an RFC 6902 `JsonPatch` (plus `setIfAbsent`)
against this node's handler codec before reviving:

```java
JsonPatch patch = JsonPatch.of(JsonPatch.setIfAbsent("/currency", "\"USD\""));
Selector sel = Selector.builder(OrdersHandler.class).errorSignature(sig).limit(200).build();
VardeAdmin.PatchPreview preview = admin.previewPatch(sel, patch);
if (preview.invalid() == 0) {
    admin.reviveWithPatch(sel, patch, VardeAdmin.PatchFailureMode.ABORT_BATCH,
        VardeAdmin.ReviveOptions.atRate(50.0));
}
```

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
| Workers for heavy topics | `varde.worker.include-topics=reports.*` | `includeTopics(List.of("reports.*"))` |
| Workers for the rest | `varde.worker.exclude-topics=reports.*` | `excludeTopics(List.of("reports.*"))` |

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

## Dashboard (`varde-ui`)

With `varde-ui` on the classpath in a Spring Boot web application, the dashboard mounts inside your own server at `/varde`
(`varde.ui.path`). It auto-enables in `dev` mode when `spring-boot-devtools` is on the classpath — which Spring Boot strips
from packaged production JARs — and stays off otherwise unless you set `varde.ui.enabled=true`. It shows
[what is wrong](#something-is-wrong), topics, tasks and their lineage, batches, workflows, feeds, schedules, nodes and
indexes, and how far running tasks have come ([`reportProgress`](tasks.md#timeouts-and-progress)). You can revive, discard,
cancel, run, suspend and resume tasks, one at a time or in bulk, edit a dead letter's payload and revive it, check whether
dead letters' payloads still decode, pause topics, feeds and schedules, run a schedule now, cancel batches, set rate limits,
change the concurrency and delete retired topics.

In `dev` mode (local development, or test environments with `varde.ui.enabled=true` and `varde.ui.mode=dev`), anonymous
operator access is enabled so you can inspect and act on tasks immediately. In production (`varde.ui.mode=protected`, the
default whenever DevTools is absent), the dashboard is **fail-closed**: it refuses to start unless you provide a
`VardeUiUserResolver` bean or have Spring Security on the classpath.

A request is given up with HTTP 503 after 30 seconds (`requestTimeout` on the builder, `varde.ui.request-timeout`), and
each of its queries after 5 or 10. At most 8 requests run at once (`maxConcurrentRequests`,
`varde.ui.max-concurrent-requests`). Every `POST` requires the `X-Varde-Csrf` header (and forwards `X-XSRF-TOKEN` when an
`XSRF-TOKEN` cookie is present).
An action that timed out may still have taken effect, so look before you repeat it. Lists are cut off at a fixed length, and
outcomes are read at most 31 days back from where the request starts.

**Non-web / standalone server:** In Spring Boot applications without Spring MVC (or with `varde.ui.standalone=true`), or
without Spring at all, `VardeUiServer` runs on its own JDK virtual-thread HTTP server (`127.0.0.1:8085`). It validates
`Host` and `Origin` on every request, refuses non-loopback addresses without `users(...)` or `authorizer(...)`, and needs
`allowedHosts` (`varde.ui.allowed-hosts`) behind a proxy or on `0.0.0.0` / `::`. To also limit how long a client may take to
send its request on the standalone server, start the JVM with `-Dsun.net.httpserver.maxReqTime=10` (seconds).

**Quarkus** serves it from its own HTTP server, with its own security; see [Quarkus](quarkus.md#dashboard).

**Any other HTTP framework (Ktor, Javalin, Jakarta Servlet, Helidon, etc.):** Build a transport-agnostic `VardeUi`
with `VardeUi.builder(varde, dataSource).basePath("/varde").build()`, pass requests through your framework's own auth
middleware, and call `vardeUi.handle(new UiRequest(...))` with the resolved `UiUser`. Workflow runs need
`.workflows(workflows)` and live feed actions need `.feeds(feeds)`. The Spring starter passes both when those modules are
on the classpath.

### Workflow runs

The workflow page shows a run's steps in a graph and on a timeline, in the order the run did them. After them come the steps
where the run goes on: the server goes through the run with the code it has, as `WorkflowAdmin.replay` does, to find them. A run
that failed or is stuck carries its error on the step it ended at. Open a step to see what it read (the run's input, or the
signal it waited for) and what it stored.

Operators can also:

- **Send a signal** to a run that has not ended: choose one of the signals that its workflow waits for, and give its payload as
  JSON, which the server reads with the codec of the signal's class. With a deduplication key, a second signal with the same key
  is dropped.
- **Reset to a step** an ended or stuck run, from the step in the graph or on the timeline: it opens again as if it had done
  only the steps before that one (`WorkflowAdmin.resetToStep`).
- **Download a snapshot** of the run, to check new code against it in a test (see
  [workflows](workflows.md#testing-new-code-against-runs-in-production)). It holds payloads, so viewers can't.

If the code of the dashboard's node does not fit the run, as when a step was added before one that the run has done, the page
says what is wrong.

### Who may do what

Varde does not ship its own login system or static bearer tokens. Instead, the embedded dashboard runs inside your
application's HTTP stack so your existing authentication and authorization package (Spring Security, OIDC/OAuth2, Apache
Shiro, Pac4j, custom JWT/session filters, or a reverse proxy) protects `/varde/**`, and a `UiUser` tells Varde what each
signed-in person may do:

- `UiUser.operator(name)`: may change things and see payloads.
- `UiUser.viewer(name)`: read-only, and task/workflow/feed payloads and the log lines of failed attempts are hidden
  (identifiers, headers and errors are still shown, so keep personal data out of those).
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
went: `anna did /api/topics/mail/pause?reason=outage: 200 {"paused":true}`. What they do to tasks, topics and batches is also in
the [history](#who-did-what), in the database.

## HTTP endpoints

With the Spring starter (for Quarkus, see its [guide](quarkus.md#admin-endpoints)):

- `/actuator/varde` is an Actuator endpoint with an overview (`schema`, `mode`, `health`, aggregated `totals`, `topics`,
  `nodes`, `snapshots`, `rateLimits`, `concurrencies`, plus optional `ui`, `feeds`, `workflows`, and `schedules`
  sections), per-topic details at `/actuator/varde/{topic}` (`404` for unknown topics), and simple topic actions. Expose
  it like any other.
- `/actuator/info` includes a zero-DB-query `varde` section (`version`, `schema`, `mode`, `running`, `healthy`,
  registered `topics`, and active `modules`), controlled by `management.info.varde.enabled`.
- When `varde-ui` is enabled, Varde logs a single clickable `Varde UI available at http://...` line on
  `ApplicationReadyEvent` with the actual bound port.
- `varde.admin.enabled=true` mounts `/varde/admin` in your own Spring MVC application, with `/varde/admin/feeds` when
  `varde-feed` runs (status, partition controls, peek, cursor/time seek, replay start/cancel, skip failing, dedup clear,
  reset, complete) and `/varde/admin/flows` when `varde-workflow` runs. It has no security of its own, so cover the path
  with yours. `varde.admin.path` moves all three, and `varde.admin.query-timeout` (default `10s`) bounds each of their
  queries.
  - All three answer an unknown task, run or feed with `404 Not Found`, bad input with `400 Bad Request`, and an
    action that does not apply now, such as feed actions before the feeds start, with `409 Conflict`.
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
  - `POST /varde/admin/flows/runs/{runId}/reset` requires `upToSeq`; a body without it is a `400 Bad Request` rather
    than a reset that drops the whole journal. Send `{"upToSeq": 0}` to replay from the start.

## Logging

A node logs what it runs once it has started, so a topic that is missing or set up another way is easy to see:

```
Varde 0.3.0 is running as node 12 (shop-1) in schema "varde"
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

### Log lines of a failed attempt

Varde can keep the last lines that a task logged with an attempt that fails. The dashboard shows them below the stack trace, and
`VardeAdmin.attemptErrors(taskId)` returns them as `logs()`. Turn it on with a property, or with
`Varde.builder(...).failureLogs(FailureLogs.defaults())`:

```yaml
varde:
  failure-logs:
    enabled: true
    mask:
      - '\b\d{11}\b' # national identity numbers
```

**It is off by default**, except with Spring Boot DevTools. Log lines may hold personal data, and this puts them in the database,
which other people may read and which keeps them for as long as the task. Values after `password=`, `token=`, `secret=` and
`api_key=`, `Authorization` headers, bearer tokens and JWTs are masked before anything is written. Names, addresses and numbers are
not, so mask those yourself with `mask`, or with `withRedactor(...)` in Java.

- **What is kept:** the last 50 lines, up to about 8 kB, and up to 1,000 characters of each. As with the stack trace, only the
  latest attempt has them, and only if the task had failed before or became a dead letter. An attempt that succeeds writes nothing.
- **Which lines:** those that your log levels let through, from the thread that runs the handler, its `onCommit` hooks, and threads
  that you gave the scope with [`TopicScope.capture()`](tasks.md#several-threads-in-one-handler). In a batch, each failed task gets
  the lines of the whole batch.
- **Not kept:** the lines of an attempt whose node died, since they were only in its memory. A workflow run that fails has its error
  in the run, not as a failed attempt, so it has no lines either. Runs whose steps are tried again, or that end as `STUCK` or
  `COMPENSATION_FAILED`, have them.
- **Who sees them:** in the dashboard, only users who may see payloads. An exported [repro](testing.md#production-repro-replay)
  keeps time, level and logger but masks the messages, unless its `ReproRedactor` has `logMessages(...)`.

The starter connects Logback, with an appender on the root logger. It misses loggers with `additivity="false"`. For another logging
framework, write an appender that passes the lines on:

```java
TaskLog log = TopicScope.log(); // null outside of a task, or if this is turned off
if (log != null) {
    log.add(event.instant(), event.level(), event.logger(), event.formattedMessage());
}
```

### Tasks that nothing handles

Tasks can wait on a topic that no running node has a handler for, usually because the
handler was renamed. A node warns about that when it starts and while it runs, and `health()` reports it once the first of
the tasks has waited for a minute. If it was renamed, give it the old
name as an [alias](tasks.md#handlers). Otherwise start a node that has the handler, or
delete the topic. A paused topic is left out.

## Health

`varde.health()` and the Actuator health indicator report:

- **`UP`**: running, with a valid lease.
- **`DEGRADED`**: working, but topic settings differ from the stored ones, database operations are saturated, a topic
  breached its `TopicHealthPolicy`, or tasks have waited for a minute on a topic that no running node handles
  (`IssueKind.NO_HANDLER`; not on a [producer-only node](#producers-and-worker-pools), which only lists them). The last two
  are in `topicIssues`. Actuator shows `UP` with `degraded: true` and any `topicIssues`, and `producerOnly: true` on a
  producer-only node.
- **`DOWN`**: not running, the last heartbeat failed, or the node is fenced because it couldn't renew its lease.

A node that is `DOWN` because it lost its database gets well by itself. Once a heartbeat gets through, it renews its lease,
or joins under a new node id if other nodes have taken over its tasks. It then interrupts the handlers that still run those
tasks, and their results aren't committed. So a liveness probe should not include Varde: a restart only makes the outage
longer. `varde.node.rejoins` and `VardeObserver.onRejoin` tell how often it happened. HikariCP waits up to 5
seconds between its attempts to connect once an outage has lasted a while, so it may take that long before work goes on.

To flag silent stalls, elevated failure rates, or queue backlogs per topic, attach a `TopicHealthPolicy` in
`configure(TopicOptions.Builder)` or set `varde.defaults.health.*` / `varde.topics.<name>.health.*`:

```java
options.healthPolicy(TopicHealthPolicy.builder()
    .maxFailureRate(0.20)
    .failureWindow(Duration.ofMinutes(15))
    .minSamples(10)
    .maxIdleTime(Duration.ofMinutes(5))
    .maxQueueSize(1_000)
    .build());
```

`maxIdleTime` flags a topic whose oldest ready task has waited past the limit. `maxFailureRate` compares failing and
dead-lettered tasks against outcomes in `failureWindow`, once at least `minSamples` outcomes are present.
`maxQueueSize` flags a topic whose live queue (`ready + active + scheduled + suspended`) exceeds the threshold. For a
global ceiling across all topics combined, set `Varde.Builder.maxTotalQueueSize(...)` (or
`varde.health.max-total-queue-size`), which reports `IssueKind.TOTAL_QUEUE_SIZE` under topic `"*"`.

With `varde-feed`, a `vardeFeed` indicator reports failing and paused feeds. Each feed configures how failures affect
health via `healthOnError`, a `FeedHealthAction` (`DOWN` by default, `DEGRADED` to stay `UP` with `degraded: true`, or
`IGNORE`) and `healthGracePeriod` to tolerate transient errors before changing status. `degraded` stays `true` while
another feed is `DOWN`, and each status query is limited to 5 seconds, so a locked or slow database reports `DOWN`
instead of hanging the health endpoint. The sources get 5 seconds together to tell how far behind they are, and the lags
of those that don't answer are left out. To also surface paused feeds or
non-completed paused partitions after a grace period, configure `healthOnPause` (`IGNORE` by default, `DEGRADED`, or
`DOWN`) and `pauseGracePeriod` (or `varde.feed.defaults.*` / `varde.feed.feeds.<name>.*`).

With `varde-workflow`, a `vardeWorkflow` indicator counts runs by status. It is `DOWN` while any run is `STUCK` or
`COMPENSATION_FAILED`, since those wait for an operator, and lists up to ten of them.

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
`maxRefreshInterval` and resets once a refresh succeeds. `VardeFeedMetrics` (`varde.feed.lag` and the other partition
gauges) and `VardeWorkflowMetrics` (`varde.workflow.runs`) work the same way, with the same `builder(...)` settings,
`refreshNow()`, `lastRefreshDuration()`, `nextRefreshDelay()` and meter-name constants; close them on shutdown too.
Under Spring the `varde.metrics.queue-*` properties apply to all three. Like the queue's oldest-task ages,
`varde.feed.cursor.age.seconds` is measured against the database's clock when the snapshot was taken, not the JVM's.

For feeds without Spring, pass `new MicrometerFeedObserver(registry)` and `new ObservationFeedObserver(observationRegistry)`
to `VardeFeeds.Builder.observer(...)`. For workflows, pass `new MicrometerWorkflowObserver(registry)` and
`new ObservationWorkflowObserver(observationRegistry)` to `VardeWorkflows.Builder.observer(...)`. For recurring schedules, pass
`new MicrometerSchedulerObserver(registry)` to `VardeScheduler`. For resilience extensions, bind
`new VardeResilienceMetrics(circuitBreakers, rateLimits, limiters, deadLetterGuards)` to `registry`.

| Meter | Watch it for |
|---|---|
| `varde.queue.oldest.ready.seconds` | Backlog: how long the oldest ready task has waited |
| `varde.queue.oldest.failing.seconds`, `varde.queue.failing` | Tasks that keep failing |
| `varde.queue.tasks` | Queue depth |
| `varde.queue.wait`, `varde.task.duration` | Time from push to start, and handler time |
| `varde.tasks.pushed`, `varde.tasks.claimed`, `varde.tasks.handled` | Throughput and outcomes |
| `varde.heartbeat.duration` | Heartbeats, tagged `alive=false` when one failed |
| `varde.node.rejoins` | How often a node lost its lease and came back under a new id: long outages, long pauses or a starved pool |
| `varde.index.bloat.ratio`, `varde.index.size.bytes` | Index health |
| `varde.feed.lag`, `varde.feed.failing` | Feeds that fall behind or stop |
| `varde.feed.poll.duration`, `varde.feed.polls`, `varde.feed.entries.*` | Feed poll latency, outcomes (`processed`, `empty`, `failed`, `skipped`, `stopped`), and raw/accepted/ingested/rejected entry counts |
| `varde.workflow.runs.attention` | Workflow runs that are stuck |
| `varde.workflow.activations`, `varde.workflow.activation.duration`, `varde.workflow.steps`, `varde.workflow.step.duration` | Workflow activation and step latency, counts, and outcomes |
| `varde.recurring.fires`, `varde.recurring.fire.duration`, `varde.recurring.fire.failures` | Recurring schedule fires, latency, and failures |
| `varde.resilience.circuit_breaker.*`, `varde.resilience.rate_limit.*`, `varde.resilience.limiter.*`, `varde.resilience.dead_letter_guard.trips`, `varde.resilience.adaptive.*` | Circuit breaker states/transitions, rate-limit deferrals, limiter utilization, topics that a `DeadLetterGuard` paused, and the limits of `AdaptiveConcurrency` |

[monitoring/grafana-dashboard.json](../monitoring/grafana-dashboard.json) is a Grafana dashboard of these meters, and
[monitoring/prometheus-alerts.yml](../monitoring/prometheus-alerts.yml) has alerts for a backlog, tasks and feeds that keep
failing, new dead letters, stuck workflow runs, failing schedules, and nodes that lose the database. Both are for Prometheus.
Import the first in Grafana, add the second to `rule_files`, and set the limits to what your topics promise. The dashboard
shows average times. For percentiles, turn histograms on for `varde.queue.wait` and `varde.task.duration`; with Spring that is
`management.metrics.distribution.percentiles-histogram.varde.queue.wait=true`.

Every node reports the whole queue, so take the highest value of a gauge over the nodes in queries of your own, and not the sum.

`ObservationVardeObserver` carries a trace from the push to the handler. Its spans are called `push orders` and
`process orders`, and have the `messaging.*` attributes that OpenTelemetry has for queues. `ObservationFeedObserver` creates a
`varde.feed.poll` observation per poll, and `ObservationWorkflowObserver` creates `varde.workflow.activation` and
`varde.workflow.step` observations for workflow activations and live steps.

An observer of your own can't disturb what it observes: what it throws is logged at debug level and otherwise ignored.

`Varde.close()` can be followed by `start()`, and so can a Spring context's `stop()`, such as when CRaC takes a checkpoint: the
node then starts again under a new id, with its feeds, schedules, workflows and dashboard.

## Tracing with OpenTelemetry (`varde-opentelemetry`)

> **Experimental.** See [experimental modules](../README.md#experimental-modules).

`varde-opentelemetry` traces Varde with nothing but `opentelemetry-api`, for applications that use OpenTelemetry without
Micrometer, such as with the Java agent:

```java
Varde varde = Varde.builder(ds)
    .observer(OpenTelemetryVardeObserver.create(GlobalOpenTelemetry.get()))
    .build();
```

With Spring, the starter registers it when there is an `OpenTelemetry` bean. Where Micrometer Observation already sends
Varde's spans to the same backend, turn one off, for example with `varde.opentelemetry.enabled=false`.

| Span | Kind | When |
|---|---|---|
| `push orders` | `PRODUCER` | A push, as a child of what was current |
| `process orders` | `CONSUMER` | A task, as a child of its push, or a batch with a link to each task's push |
| The step's name | `INTERNAL` | A named `Pipeline` step, inside the task's span |

Spans have `messaging.system=varde`, `messaging.destination.name`, `messaging.operation.name` and `.type`, and a task's
also `messaging.message.id`, `varde.task.identifier` and `varde.task.failures`. A failure marks the span as an error. The
push stores the trace's context, as W3C `traceparent`, `tracestate` and `baggage` or what your propagators write, in the
task's `system_meta`, so the handler continues the producer's trace on whichever node runs it. A task whose `system_meta`
has none continues the `traceparent` in its headers, which a system outside Varde may set.

To have [task headers](tasks.md#headers-that-follow-the-work) in the baggage while a handler runs, name them in
`varde.headers.baggage`, or pass them to `OpenTelemetryVardeObserver.create(openTelemetry, List.of(HeaderKey.TENANT_ID))`.
**OpenTelemetry sends baggage along with calls to other services**, also those of other companies, so name only what they may see.

## Indexes

Varde does not rebuild its indexes. After a large backlog has drained, those on `varde.run_queue` keep their size until
Postgres reuses the space, which costs disk but hardly any speed. If `varde.index.bloat.ratio` stays high and you want
the disk back, run `REINDEX TABLE CONCURRENTLY varde.run_queue` when little else is going on.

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
