# Before production

What to look at before real work depends on Varde. Most of it is fine as it comes; the first part is not.

## You have to do these

- [ ] **Handlers may run twice.** A node that dies in the middle leaves its tasks to another one. Give calls to other systems an
  idempotency key, `task.idempotencyKey()`, or keep their results with [`task.once`](tasks.md#steps-that-run-once).
  [Guarantees](guarantees.md#running-more-than-once) lists when it happens.
- [ ] **Decide who sees the dashboard and the admin API.** The [dashboard](operations.md#who-may-do-what) refuses to start in
  production until you say who its users are. `/varde/admin` is off until you turn it on, and then has **no security of its own**:
  [cover the path](admin-api.md) with yours. The same goes for the Actuator endpoint `varde`, if you expose it.
- [ ] **Give pods time to stop.** Set `terminationGracePeriodSeconds` to more than `varde.shutdown-drain-timeout`, which is 30
  seconds, the default of Kubernetes. Tasks of a pod that is killed wait for `varde.node-lease`, another 30.
- [ ] **Leave Varde out of the liveness probe.** It is `DOWN` while the database is, and gets well by itself. A restart only makes
  the [outage longer](operations.md#health). Spring Boot's own liveness group doesn't have it unless you add it.
- [ ] **Be told when something is wrong.** Load [the alerts](../monitoring/prometheus-alerts.yml) and
  [the Grafana dashboard](../monitoring/grafana-dashboard.json), and set the limits to what your topics promise. Without
  Prometheus, watch the [age of the oldest ready task and the number of dead letters](operations.md#metrics-and-tracing-varde-micrometer).

## The database

- [ ] **Who creates the tables?** Varde does when it starts, and then needs the right to. If your application's user must not have
  it, set `varde.migrate-schema=false` and let [Flyway, Liquibase or a script](configuration.md#schema-migration) do it.
- [ ] **PgBouncer** in transaction mode swallows notifications. Point `varde.listen-url` at Postgres itself, and see
  [JDBC settings](configuration.md#jdbc-settings) for prepared statements. Without it all works, but nodes only poll.
- [ ] **Connections.** Varde uses your pool, and holds no connection while a handler runs. In Spring, each node that runs tasks opens
  two more for its heartbeats, and one to listen. Count them for all pods, also those of a rolling deploy, against `max_connections`.
- [ ] **Long transactions** keep vacuum from cleaning up, and claims get slower. Set `idle_in_transaction_session_timeout`, and run
  reports on [a replica without `hot_standby_feedback`](operations.md#long-transactions).
- [ ] **Let Varde see them:** `GRANT pg_read_all_stats TO <Varde's user>`. Otherwise [`diagnose`](operations.md#something-is-wrong)
  can't tell how long the sessions of other users have been open.
- [ ] **Backups** have the queue in them, in step with your own tables. Stop all nodes before you
  [restore one](guarantees.md#what-varde-needs-from-postgres).

## The topics

- [ ] **How long finished tasks are kept.** Those that succeeded are kept only if you ask for it, and dead letters until someone
  revives or discards them. [Retention](tasks.md#retention) changes both, for each topic.
- [ ] **Time limits.** A handler is interrupted after 30 minutes (`batchDeadline`). Set an
  [`executionTimeout`](tasks.md#timeouts-and-progress) that fits, and time limits on your HTTP clients too.
- [ ] **What is in a task.** Payloads and headers are stored as they are, and viewers of the dashboard see identifiers, headers and
  errors. Keep personal data out of those three. Store large documents elsewhere and push their name.
- [ ] **A web tier of its own?** Set `varde.mode=producer-only` where nothing but pushing should happen. See
  [producers and worker pools](operations.md#producers-and-worker-pools).

## Try it once

- [ ] Stop a node in the middle of a task, with `kill -9`, and see the task run again on another.
- [ ] Make a handler throw until its attempts are used up, and see that somebody is told, and who.
- [ ] Revive the dead letter from the dashboard.
- [ ] Restart Postgres while tasks run.

The [shop example](../examples/shop/README.md) goes through most of this, if you want to see it before you have an application.
