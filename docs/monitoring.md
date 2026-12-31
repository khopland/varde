# Monitoring

Logs, health, metrics and traces. See [operations](operations.md) for what to do when something is wrong.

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
  (`IssueKind.NO_HANDLER`; not on a [producer-only node](operations.md#producers-and-worker-pools), which only lists them). The last two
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
