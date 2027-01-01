# Moving from db-scheduler

[db-scheduler](https://github.com/kagkarlsson/db-scheduler) and Varde are close relatives: both keep tasks in your database
and can commit them together with your own rows. So most of the move is a new handler that calls the code you have. If you
are not sure that you want to move, read [Is Varde for you?](comparison.md) first.

Checked with db-scheduler 17.3.

## What works differently

- **An identifier is not unique.** db-scheduler keeps [one execution per task name and instance
  id](https://github.com/kagkarlsson/db-scheduler#one-time-task). Varde queues every push. Add `dedupKey(id)` where a second
  push must be ignored while the first one waits or runs.
- **Failing ends.** A one-time task is by default [tried again every 5
  minutes](https://github.com/kagkarlsson/db-scheduler#task-configuration), for as long as it fails. Varde makes 5 attempts
  with growing pauses, and then keeps the task as a dead letter that you can look at and revive.
- **Tasks start at once.** db-scheduler looks for due tasks [every 10
  seconds](https://github.com/kagkarlsson/db-scheduler#consider-tuning) unless you tell it otherwise. In Varde, a push wakes
  a worker.
- **Long tasks need two settings.** A stopping db-scheduler [waits up to 30
  minutes](https://github.com/kagkarlsson/db-scheduler#consider-tuning) for its tasks. Varde waits 30 seconds
  (`varde.shutdown-drain-timeout`), and interrupts a handler after 30 minutes (`batchDeadline`) also when nothing is
  stopping.

## How the concepts map

| db-scheduler | Varde |
|---|---|
| [`TaskDescriptor`](https://github.com/kagkarlsson/db-scheduler#one-time-task) with a name and a data class | A [`TopicRef<T>`](tasks.md#topics-and-handlers) and a [`TopicHandler<T>`](tasks.md#topics-and-handlers) |
| Instance id | The identifier, with `dedupKey(id)` if it has to be unique |
| `scheduleIfNotExists(instance.scheduledTo(time))` | `varde.topic(...).draft(id, data).runAt(time).dedupKey(id).push()` |
| `scheduleBatch(...)` | [`varde.pushAll(...)`](tasks.md#pushing), or a [batch](tasks.md#batches) if something has to happen when all are done |
| `cancel(instance)` | `varde.cancelPending(REMINDER, id)` |
| [`onFailure(FailureHandler)`](https://github.com/kagkarlsson/db-scheduler#task-configuration) | [`RetryPolicy`](tasks.md#decisions). `maxRetries(4)` doesn't count the first try, so it is `attempts(5)` |
| `thenRemove()` after the last retry | A dead letter, and a task on the topic's [`onDeadLetter`](tasks.md#when-a-task-fails-for-good) if it has one |
| [`Schedules.cron(...)`](https://github.com/kagkarlsson/db-scheduler#schedules), with seconds first | [`RecurringSchedule.cron(...)`](schedules.md#recurring-schedules-varde-recurring), without seconds: `0 0 3 * * *` becomes `0 3 * * *` |
| `FixedDelay`, counted from the end of the last run | `RecurringSchedule.fixedRate(...)`, counted from start to start |
| A recurring task never overlaps itself | Give its handler `Ordering.SINGULAR`, if a run can take longer than the time to the next |
| [`Tasks.recurringWithPersistentSchedule`](https://github.com/kagkarlsson/db-scheduler#dynamic-recurring-task) | `VardeScheduler.register(...)` and `delete(name)` while the application runs |
| [`threads`](https://github.com/kagkarlsson/db-scheduler#consider-tuning), shared by all tasks | `concurrency`, for each topic |
| [`priority(n)`](https://github.com/kagkarlsson/db-scheduler#consider-tuning), once it is enabled | `priority(n)`, always on. Higher goes first in both |
| [Heartbeats and dead executions](https://github.com/kagkarlsson/db-scheduler#dead-executions) | The same idea, with a [lease per node](guarantees.md#running-more-than-once) of 30 seconds |
| [Data serialized by Java](https://github.com/kagkarlsson/db-scheduler#one-time-tasks), unless you choose another serializer | JSON. The data class no longer has to be `Serializable` |

## Before and after

A reminder three days after an order:

```java
// Before
static final TaskDescriptor<Reminder> REMINDER = TaskDescriptor.of("payment-reminder", Reminder.class);

@Bean
Task<Reminder> reminderTask(Mails mails) {
    return Tasks.oneTime(REMINDER)
        .onFailure(FailureHandler.<Reminder>maxRetries(4).withBackoff(Duration.ofSeconds(10)).thenRemove())
        .execute((instance, context) -> mails.sendReminder(instance.getData()));
}

@Transactional
public void placeOrder(Order order) {
    orders.save(order);
    scheduler.scheduleIfNotExists(REMINDER.instance(order.id())
        .data(new Reminder(order.id(), order.email()))
        .scheduledTo(Instant.now().plus(Duration.ofDays(3))));
}
```

```java
// After
static final TopicRef<Reminder> REMINDER = TopicRef.of("payment-reminder", Reminder.class);

@Component
class ReminderHandler implements TopicHandler<Reminder> {

    private final Mails mails;

    ReminderHandler(Mails mails) {
        this.mails = mails;
    }

    @Override
    public TopicRef<Reminder> topic() {
        return REMINDER;
    }

    @Override
    public void configure(TopicOptions.Builder options) {
        options.retryPolicy(RetryPolicy.standard()
            .attempts(5)
            .withBackoff(Duration.ofSeconds(10), Duration.ofMinutes(5)));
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
Task<Void> nightlyReportTask(Reports reports) {
    return Tasks.recurring("nightly-report", Schedules.cron("0 0 3 * * *", ZoneId.of("Europe/Oslo")))
        .execute((instance, context) -> reports.send());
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

Without Spring, the push goes through your own connection: see [`examples/plain-java`](../examples/plain-java).

## Running both while the old queue drains

Both keep to their own tables, so they can run in one application. Move one task at a time if you like.

1. **Add the Varde handler, and push new tasks to it.** Leave the old `Task<Reminder>` bean where it is. db-scheduler goes on
   with what it has.
2. **Turn off the old schedules in the same release**, or the report is sent twice. Don't remove the recurring task. Give it
   a [disabled schedule](https://github.com/kagkarlsson/db-scheduler#disabled-schedules), and db-scheduler removes its row at
   the next start:

   ```java
   @Bean
   Task<Void> nightlyReportTask() {
       return Tasks.recurring("nightly-report", Schedules.parseSchedule("-"))
           .execute((instance, context) -> {});
   }
   ```

   A node of the old release that starts after this one brings the row back. So roll out at a time when the schedule isn't
   due, and check the table afterwards.
3. **Wait until this returns nothing:**

   ```sql
   SELECT task_name, count(*), max(execution_time) FROM scheduled_tasks GROUP BY task_name;
   ```

4. **Remove db-scheduler** and its table.

**Don't remove a task that still has rows.** db-scheduler doesn't run what it finds no definition for, and
[deletes it after a while](https://github.com/kagkarlsson/db-scheduler#unresolved-tasks), by default 14 days.

**While both run, neither knows the other's tasks.** A `dedupKey` doesn't see an execution with the same id in
`scheduled_tasks`. If the same id can be scheduled again, look for it there first, with
`scheduler.getScheduledExecution(REMINDER.instanceId(id))`.

**If you have to go back** to the old release, the tasks in Varde stay where they are and wait for the new one.

### Tasks that are due in months

You don't have to wait for them. With db-scheduler's Spring Boot starter, `SchedulerClient` joins your transaction, so a task
can be moved with no moment where it exists twice or not at all:

```java
@Transactional
public void moveReminders() {
    for (ScheduledExecution<Reminder> old : scheduler.getScheduledExecutionsForTask("payment-reminder", Reminder.class)) {
        varde.topic(REMINDER)
            .draft(old.getTaskInstance().getId(), old.getData())
            .runAt(old.getExecutionTime())
            .dedupKey(old.getTaskInstance().getId())
            .push();
        scheduler.cancel(old.getTaskInstance());
    }
}
```

`cancel` throws if the task has started or finished in the meantime. Then nothing is moved, and you run it again. Without the
starter, give the `Scheduler` a
[`TransactionAwareDataSourceProxy`](https://github.com/kagkarlsson/db-scheduler#things-to-note--gotchas), or the two are not
one transaction.
