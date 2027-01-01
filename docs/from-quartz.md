# Moving from Quartz

[Quartz](https://www.quartz-scheduler.org) is a scheduler: it is about *when* something runs. Its
[FAQ](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/faq.html) says that it "is not a job queue - though it is
often used as one". Varde is a queue that also has schedules. So moving pays off for jobs that are really work to do: a mail
to send after an order, with a retry if it fails.

**Stay with Quartz**, or look further, if you need its schedules: calendars that leave out holidays, rules for each kind of
missed run, or cron fields such as "the last Friday of the month". Varde has five-field cron and a fixed rate. If you are not
sure, read [Is Varde for you?](comparison.md) first.

Checked with Quartz 2.5, with its tables in Postgres, and Spring Boot 4.

## What works differently

- **Varde tries again.** Quartz has no retries with a pause. Its [best
  practices](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/best-practices.html) tell a job to catch everything
  and reschedule itself. In our trial, a one-off job that threw was gone. In Varde, a handler can throw: it is tried 5 times,
  and then kept as a dead letter.
- **Varde runs a task again after a crash.** A Quartz job that was running on a node that died is run again only if it
  [requests recovery](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-03.html). So make
  sure that your handlers can [run more than once](guarantees.md#running-more-than-once).
- **Nodes don't wait for each other.** A Quartz cluster takes [one lock for all
  nodes](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/configuration/ConfigJDBCJobStoreClustering.html), and
  gets slower beyond about three. Varde's nodes skip what another node has taken. Their clocks don't have to agree either.
- **One row, not three.** A one-off job is a job, a trigger and its details, each with a name. In Varde it is one task.

## How the concepts map

| Quartz | Varde |
|---|---|
| [`Job`](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-03.html) | A [`TopicRef<T>`](tasks.md#topics-and-handlers) and a [`TopicHandler<T>`](tasks.md#topics-and-handlers) |
| `JobDataMap` | The payload, usually a record |
| `JobKey` | The identifier. It is not unique: add `dedupKey(id)` if it has to be |
| [Trigger](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-04.html) with a `startAt` | `varde.topic(...).draft(id, payload).runAt(instant).push()` |
| [`CronTrigger`](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/crontrigger.html) | [`RecurringSchedule.cron(...)`](schedules.md#recurring-schedules-varde-recurring); see [below](#cron-expressions) |
| Dynamic / per-tenant `CronTrigger`s created at runtime | [Dynamic and per-tenant schedules](schedules.md#dynamic-and-per-tenant-schedules), using `CronExpression` and `replace` |
| `SimpleTrigger` that repeats | `RecurringSchedule.fixedRate(...)` |
| `triggerJob(key)` | `varde.push(...)`, `VardeScheduler.triggerNow(name)`, or **Run now** in the dashboard |
| `unscheduleJob`, `deleteJob` | `varde.cancelPending(REMINDER, id)` |
| `JobExecutionException` that refires, or a job that reschedules itself | Throw, or return `Decision.retryAfter(delay, cause)` |
| [`@DisallowConcurrentExecution`](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-03.html) | `Ordering.SINGULAR`, one at a time for each identifier |
| `@PersistJobDataAfterExecution` | Keep that in your own table, and write it with `task.onCommit(...)` |
| [Misfire instructions](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-04.html) | A one-off task runs as soon as a node is there. A schedule that missed several times runs once |
| [Calendars](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-04.html) | None. Let the handler look at the date, and return `Decision.filtered("holiday")` |
| Job chaining with a listener | [Follow-up tasks](tasks.md#follow-up-tasks), which commit together with the task before them |
| `threadCount`, shared by all jobs | `concurrency`, for each topic |
| [Priority](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/tutorial-lesson-04.html), between triggers that fire at the same time | `priority(n)`, between all waiting tasks of a topic |
| `JobStoreTX`, or [`LocalDataSourceJobStore`](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/scheduling/quartz/LocalDataSourceJobStore.html) with Spring | Pushes join your transaction in both cases |

### Cron expressions

A [Quartz expression](https://www.quartz-scheduler.org/documentation/quartz-2.5.x/tutorials/crontrigger.html) has six or
seven fields, Varde's have five. To convert one:

1. Take away the seconds in front and the year at the end. Varde can't start a schedule on a given second.
2. Replace `?` with `*`.
3. **Subtract one from the days of the week that are numbers.** Sunday is 1 in Quartz, and 0 in Varde. Names such as `MON`
   and `JAN` stay as they are.
4. `L`, `W` and `#` don't exist here. Use a schedule that fires more often, and let the handler return
   `Decision.filtered(...)` on the other days.

| Quartz | Varde | |
|---|---|---|
| `0 0 3 * * ?` | `0 3 * * *` | Every night at 3 |
| `0 0/15 8-17 ? * MON-FRI` | `*/15 8-17 * * MON-FRI` | Every 15 minutes in working hours |
| `0 30 6 ? * 2` | `30 6 * * 1` | Mondays at 6:30 |

A time that doesn't exist on the day the clocks go forward is skipped by Quartz. Varde fires it once, right after the change.

## Before and after

A reminder three days after an order:

```java
// Before
public class ReminderJob implements Job {
    // ...
    @Override
    public void execute(JobExecutionContext context) {
        JobDataMap data = context.getMergedJobDataMap();
        mails.sendReminder(new Reminder(data.getString("orderId"), data.getString("email")));
    }
}

@Transactional(rollbackFor = Exception.class)
public void placeOrder(Order order) throws SchedulerException {
    orders.save(order);
    scheduler.scheduleJob(
        newJob(ReminderJob.class).withIdentity(order.id(), "reminders")
            .usingJobData("orderId", order.id())
            .usingJobData("email", order.email())
            .build(),
        newTrigger().withIdentity(order.id(), "reminders")
            .startAt(Date.from(Instant.now().plus(Duration.ofDays(3))))
            .build());
}
```

```java
// After
record Reminder(String orderId, String email) {}
static final TopicRef<Reminder> REMINDER = TopicRef.of("payment-reminder", Reminder.class);

@Component
class ReminderHandler implements TopicHandler<Reminder> {
    // ...
    @Override
    public TopicRef<Reminder> topic() {
        return REMINDER;
    }

    @Override
    public Decision handle(Task<Reminder> task) {
        mails.sendReminder(task.payload());
        return Decision.success();
    }
}

@Transactional
public void placeOrder(Order order) {
    orders.save(order);
    varde.topic(REMINDER)
        .draft(order.id(), new Reminder(order.id(), order.email()))
        .delay(Duration.ofDays(3))
        .dedupKey(order.id())
        .push();
}
```

A report every night:

```java
// Before
@Bean
JobDetail nightlyReportJob() {
    return newJob(NightlyReportJob.class).withIdentity("nightly-report").storeDurably().build();
}

@Bean
Trigger nightlyReportTrigger(JobDetail nightlyReportJob) {
    return newTrigger().forJob(nightlyReportJob).withIdentity("nightly-report")
        .withSchedule(cronSchedule("0 0 3 * * ?").inTimeZone(TimeZone.getTimeZone("Europe/Oslo")))
        .build();
}
```

```java
// After
static final TopicRef<Void> NIGHTLY_REPORT = TopicRef.keyOnly("nightly-report");

@Component
class NightlyReportHandler implements TopicHandler<Void> {
    // ...
    @Override
    public TopicRef<Void> topic() {
        return NIGHTLY_REPORT;
    }

    @Override
    public Decision handle(Task<Void> task) {
        reports.send();
        return Decision.success();
    }
}

@Bean
RecurringSchedule<Void> nightlyReport() {
    return RecurringSchedule.cron("nightly-report", NIGHTLY_REPORT, "nightly-report",
        "0 3 * * *", ZoneId.of("Europe/Oslo"));
}
```

## Running both while the old queue drains

Both keep to their own tables, so they can run in one application. Move one job at a time if you like.

1. **Add the Varde handler, and push new tasks to it.** Keep the old `Job` class. Quartz goes on with the triggers it has.
2. **Delete the old schedules in the same release**, or the report is sent twice. Taking away the beans is not enough: the
   trigger stays in the database and goes on firing.

   ```java
   @Bean
   ApplicationRunner dropOldSchedules(Scheduler scheduler) {
       return args -> scheduler.deleteJob(JobKey.jobKey("nightly-report"));
   }
   ```

   A node of the old release that starts after this one brings the trigger back. So roll out at a time when the schedule
   isn't due, and check the table afterwards.
3. **Wait until this returns nothing:**

   ```sql
   SELECT trigger_group, trigger_state, count(*), to_timestamp(max(next_fire_time) / 1000) AS last
   FROM qrtz_triggers GROUP BY trigger_group, trigger_state;
   ```

   A one-off trigger goes away when it has fired. One in the state `ERROR` doesn't: Quartz could not load its class.
4. **Remove Quartz** and the tables `qrtz_*`.

**If you have to go back** to the old release, the tasks in Varde stay where they are and wait for the new one.

### Jobs that are due in months

You don't have to wait for them. With Spring's `SchedulerFactoryBean`, which Spring Boot uses, Quartz [joins your
transaction](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/scheduling/quartz/LocalDataSourceJobStore.html),
so a job can be moved with no moment where it exists twice or not at all:

```java
@Transactional(rollbackFor = Exception.class)
public void moveReminders() throws SchedulerException {
    for (TriggerKey key : scheduler.getTriggerKeys(GroupMatcher.triggerGroupEquals("reminders"))) {
        Trigger old = scheduler.getTrigger(key);
        if (old == null || old.getNextFireTime() == null) {
            continue; // it has run in the meantime
        }
        JobDataMap data = scheduler.getJobDetail(old.getJobKey()).getJobDataMap();
        if (scheduler.unscheduleJob(key)) {
            varde.topic(REMINDER)
                .draft(key.getName(), new Reminder(data.getString("orderId"), data.getString("email")))
                .runAt(old.getNextFireTime().toInstant())
                .dedupKey(key.getName())
                .push();
        }
    }
}
```

This is for triggers in a `DataSource` that your own tables use too (`spring.quartz.job-store-type=jdbc`). With the default,
`memory`, jobs are gone at each restart, and there is nothing to drain.
