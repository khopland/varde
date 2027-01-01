# Before production

What to look at before real work depends on Varde. Most of it is fine as it comes; the first part is not.

## You have to do these

- [ ] **Handlers may run twice.** A node that dies in the middle leaves its tasks to another one. Give calls to other systems an
  idempotency key, `task.idempotencyKey()`, or keep their results with [`task.once`](long-tasks.md#steps-that-run-once).
  [Guarantees](guarantees.md#running-more-than-once) lists when it happens.
- [ ] **Decide who sees the dashboard and the admin API.** Both are off until you turn them on.
  - With Spring Security, **everyone who can sign in to your application may look at the
    [dashboard](dashboard.md#who-may-do-what)**, unless you limit `/varde/**` to a role or register a `VardeUiUserResolver`.
  - In a Spring MVC application without Spring Security, it refuses to start until you register a `VardeUiUserResolver`.
  - In an application without Spring MVC, or with `varde.ui.standalone=true`, it has a server of its own on `127.0.0.1:8085`.
    **Anyone who reaches that port may look, also at payloads**, until you name its users with a `VardeUiConfigurer`.
  - Never set `varde.ui.mode=dev` in production: anyone may then look, and change things.
  - `/varde/admin` has **no security of its own**: [cover the path](admin-api.md) with yours. The same goes for the Actuator
    endpoint `varde`, if you expose it.
- [ ] **Give pods time to stop.** Spring Boot first waits for open HTTP requests, up to
  `spring.lifecycle.timeout-per-shutdown-phase` (30 seconds), and then Varde for its handlers, up to
  `varde.shutdown-drain-timeout` (30 seconds). Set `terminationGracePeriodSeconds` to more than both: 70 with these defaults,
  where Kubernetes gives 30. Tasks of a pod that is killed wait for `varde.node-lease`, another 30.
- [ ] **Leave Varde out of the liveness probe.** It is `DOWN` while the database is, and gets well by itself. A restart only
  makes the [outage longer](monitoring.md#health). Spring Boot's own liveness group doesn't have it unless you add it.
- [ ] **Be told when something is wrong.** Add `varde-micrometer`, load [the alerts](../monitoring/prometheus-alerts.yml) and
  [the Grafana dashboard](../monitoring/grafana-dashboard.json), and set the limits to what your topics promise. Check that
  Prometheus has `varde_queue_tasks`: without the metrics no alert ever fires. Without Prometheus, watch the [age of the oldest
  ready task and the number of dead letters](monitoring.md#metrics-and-tracing-varde-micrometer).

## The database

- [ ] **Who creates the tables?** Varde does when it starts, and then needs the right to. If your application's user must not
  have it, set `varde.migrate-schema=false` and let [Flyway, Liquibase or a script](configuration.md#schema-migration) do it.
  That page has the rights that your application's user then needs.
- [ ] **PgBouncer** in transaction mode swallows notifications. Point `varde.listen-url` at Postgres itself, and see
  [JDBC settings](configuration.md#jdbc-settings) for prepared statements. Without it all works, but nodes only poll.
- [ ] **Connections.** Varde uses your pool, and holds no connection while a handler runs. Each node that runs tasks opens one
  more to listen, and in Spring with HikariCP up to two for its heartbeats. Count them for all pods, also those of a rolling
  deploy, against `max_connections`.
- [ ] **Long transactions** keep vacuum from cleaning up, and claims get slower. Set `idle_in_transaction_session_timeout`, and
  run reports on [a replica without `hot_standby_feedback`](database.md#long-transactions).
- [ ] **Let Varde see them:** `GRANT pg_read_all_stats TO <Varde's user>`. Otherwise
  [`diagnose`](operations.md#something-is-wrong) can't tell how long the sessions of other users have been open.
- [ ] **Backups** have the queue in them, in step with your own tables. Stop all nodes before you
  [restore one](guarantees.md#what-varde-needs-from-postgres).

## The topics

- [ ] **How long finished tasks are kept.** Those that succeeded are kept only if you ask for it, and dead letters until someone
  revives or discards them. [Retention](tasks.md#retention) changes both, for each topic.
- [ ] **Time limits.** A handler is interrupted after 30 minutes (`batchDeadline`). Set an
  [`executionTimeout`](long-tasks.md#timeouts-and-progress) that fits, and time limits on your HTTP clients too.
- [ ] **What is in a task.** Payloads and headers are stored as they are, and viewers of the dashboard see identifiers, headers
  and errors. Keep personal data out of those three. Store large documents elsewhere and push their name.
- [ ] **A web tier of its own?** Set `varde.mode=producer-only` where nothing but pushing should happen. See
  [producers and worker pools](operations.md#producers-and-worker-pools).

## Deploys

- [ ] **Raise a topic's [`settingsVersion`](tasks.md#options)** when you change its ordering, retries, retention or
  another stored setting. New nodes refuse to start if you forget.
- [ ] **Upgrade Varde [one release at a time](configuration.md#upgrading).** Then old and new nodes can run together.

## Try it once

- [ ] Stop a node in the middle of a task, with `kill -9`, and see the task run again on another.
- [ ] Make a handler throw until its attempts are used up, and see that somebody is told, and who.
- [ ] Revive the dead letter from the dashboard.
- [ ] Restart Postgres while tasks run.

The [shop example](../examples/shop/README.md) lets you try the first and the last of these before you have an application.
