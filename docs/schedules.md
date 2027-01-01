# Schedules and rate limits

Tasks that run at set times, and limits on how fast tasks run. See [tasks](tasks.md) for topics and handlers.

## Recurring schedules (`varde-recurring`)

Declare schedules as beans. They live in `varde.schedule`, and one node fires each of them:

```java
@Bean
RecurringSchedule<String> nightlyDigest() {
    return RecurringSchedule.cron("nightly-digest", Topics.DIGEST, "digest", "send",
        "0 3 * * *", ZoneId.of("Europe/Oslo"));
}
```

With Spring, `@VardeScheduled` runs a method of a bean on a schedule, once per time in the whole cluster:

```java
@VardeScheduled(cron = "0 7 * * 1-5", zone = "Europe/Oslo")
void sendDailyDigest() { ... }

@VardeScheduled(name = "refresh-rates", fixedRate = "${rates.refresh:15m}")
void refreshRates() { ... }
```

Each such method has a topic `scheduled.<name>` of its own, with the default options and retries. The name is by default
the bean's class and the method, such as `report-service.send-daily-digest`; give one that stays put with `name`, since
a new name starts a new schedule. The method takes nothing or the `Task`.

`RecurringSchedule.fixedRate(...)` takes a `Duration` instead. Cron expressions have five fields, with optional month
and day names (`0 7 * * MON-FRI`) and nicknames such as `@hourly`, `@daily` and `@weekly`. A time skipped by a
daylight-saving change fires once after the change. When clocks go back, a time in the repeated hour fires once, such as
`30 2 * * *`, but an expression whose minute or hour starts with `*`, such as `*/10 * * * *`, fires in both hours. Schedules coalesce: if the previous
task is still waiting, the new one merges into it. A schedule that was paused skips the times it missed and fires at its
next regular one after it is resumed. Without Spring, create a `VardeScheduler`.

`task.scheduledFor()` is the time that a task is for, which a report for a certain day should go by instead of the clock:

```java
Instant due = task.scheduledFor(); // 03:00, also when the task runs at 03:07, or is retried or revived the day after
LocalDate day = due.atZone(ZoneId.of("Europe/Oslo")).toLocalDate().minusDays(1);
```

When one task makes up for times that were missed, it is the first of them. When a schedule fires while its last task is
still waiting, the task that they merge into is for the later time. It is null for a task that no schedule pushed.

**Run now** in the [dashboard](dashboard.md#dashboard-varde-ui) and `VardeScheduler.triggerNow(name)` push a schedule's task at
once, also while the schedule is paused. Its next time stays as it is, and the task is for the time it was pushed.

### Dynamic and per-tenant schedules

`RecurringSchedule` and `@VardeScheduled` are for application-level schedules declared in code. When users or tenants
configure their own cron expressions and time zones at runtime, keep each tenant's configuration (`cron`, `zone`,
`enabled`) in your own table and drive it with a self-rescheduling `Ordering.SINGULAR` topic with `replaceable(true)`:

```java
static final TopicRef<Void> TENANT_REPORT = TopicRef.keyOnly("tenant-report");

@Bean
VardeConfigurer tenantReportTopic(TenantSchedules schedules, ReportService reports) {
    return varde -> varde.topic(
        TENANT_REPORT,
        opts -> opts.ordering(Ordering.SINGULAR).replaceable(true),
        task -> {
            String tenantId = task.identifier();
            reports.sendFor(tenantId);
            task.onCommit(conn -> schedules.findEnabled(conn, tenantId).ifPresent(cfg -> {
                Instant nextRun = CronExpression.parse(cfg.cron()).nextAfter(Instant.now(), cfg.zone());
                task.push(TaskDraft.builder(TENANT_REPORT, tenantId)
                    .replace()
                    .runAt(nextRun)
                    .build());
            }));
            return Decision.success();
        });
}
```

When a tenant creates, updates or disables their schedule, update the waiting task in the same `@Transactional` write:

```java
@Transactional
public void saveSchedule(String tenantId, String cron, ZoneId zone, boolean enabled) {
    CronExpression parsed = CronExpression.parse(cron); // validates before saving
    schedules.upsert(tenantId, cron, zone.getId(), enabled);
    if (!enabled) {
        varde.cancelPending(TENANT_REPORT, tenantId);
        return;
    }
    Instant nextRun = parsed.nextAfter(Instant.now(), zone);
    varde.push(TaskDraft.builder(TENANT_REPORT, tenantId)
        .replace()
        .runAt(nextRun)
        .build());
}
```

- **Same cron engine.** `CronExpression` from `varde-recurring` exposes `parse(String)`, `nextAfter(Instant, ZoneId)` and
  `nextAfter(ZonedDateTime)` with the same five-field Vixie syntax and DST handling as `VardeScheduler`.
- **Atomic updates and cancellation.** Because the topic has `replaceable(true)`, `.replace()` cancels the previous
  waiting firing (and any dead letter) and inserts the new one in your transaction, and `varde.cancelPending(...)` uses an
  index instead of scanning the queue.
- **No overlapping runs or duplicates.** `Ordering.SINGULAR` keeps at most one firing per tenant running at a time.
  Reading the latest config in `task.onCommit(...)` stops the chain if the tenant disabled their schedule while a run was
  in flight, and staging the next task with `.replace()` ensures a concurrent schedule edit never leaves two waiting tasks.
- **Dead letters.** If a firing exhausts retries and becomes a dead letter, the chain pauses until an operator revives it
  (which resumes the chain once it succeeds) or the tenant saves their schedule again (since `.replace()` clears the dead
  letter and schedules the next firing). To go on by yourself, set [`onDeadLetter`](tasks.md#when-a-task-fails-for-good) to a
  topic whose handler pushes the tenant's next run, without `.replace()` if the dead letter should stay.

## Rate limits (`varde-ratelimit`)

A `RateLimit` works in front of the claim, so tasks it holds back stay queued. Register it as a bean or with
`Varde.Builder.extension(...)`.

```java
RateLimit.builder(100, Duration.ofSeconds(1)).burst(20).topics(Topics.EMAILS).build();
```

A `RateLimit` keeps its token buckets in Postgres (`varde.rate_limit_bucket`), so all nodes together share one rate and
burst. Nodes that don't run a topic take nothing from its bucket. Each claim costs an extra statement or two, which don't
wait for the disk: if Postgres crashes, a few tokens may be spent twice. Options:

- `.name("partner-api").shared()` puts several topics on one bucket (a shared limit needs a name so another shared limit
  doesn't use the same bucket).
- `.syncFromDatabase()` picks up limits that an operator sets with `RateLimitAdmin.of(varde).set(...)`, on every node within
  one sync interval. A worker the old limit held back waits at most that long before it looks again. A `.shared()` limit is
  set by its own name, `set("partner-api", ...)`. No topic with a limit of its own may have the same name.
- `limit.update(...)` changes the rate on the node you call it on.

A worker without tokens sleeps until the next one is due. With more than 20 a second it sleeps for about 50 ms instead, and
claims the few that came meanwhile together.

It applies to every topic the node processes unless you narrow it with `.topics(Topics.EMAILS, ...)`,
`.topicNames("name", ...)` or `.appliesTo((topic, options) -> ...)`.

For something else that should hold back claims, such as a circuit breaker, implement `TopicExtension` and test it with
`ExtensionHarness` from `varde-junit`. See [extensions](extensions.md).
