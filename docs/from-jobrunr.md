# Moving from JobRunr

[JobRunr](https://www.jobrunr.io) runs a lambda later, on another thread or node. Varde runs a handler for a row of data.
That is the biggest change when you move. If you are not sure that you want to, read [Is Varde for you?](comparison.md)
first.

Checked with the open source edition of JobRunr 9.1. *Pro* below marks what its documentation says is in the paid edition.

## What works differently

- **A task is data, not a method call.** JobRunr stores the class, the method and the arguments, so a job [fails if they are
  gone](https://www.jobrunr.io/en/documentation/scheduler/pro/migrations/) after a deploy. Varde stores the topic's name and
  a payload. Because the name lives in `TopicRef`, classes and methods can be renamed freely.
- **A push is part of your transaction.** In JobRunr that is
  [Pro](https://www.jobrunr.io/en/documentation/scheduler/pro/transactions/). In the open source edition, a job is saved even
  if your `@Transactional` method rolls back. If you have code that makes up for it, such as an outbox or a job that checks
  whether its order exists, you can delete it.
- **There are fewer retries.** JobRunr makes
  [10 retries](https://www.jobrunr.io/en/documentation/executor/dealing-with-exceptions/), with pauses that grow from 3
  seconds to 16 hours. Varde makes 5 attempts within a minute. Set a `RetryPolicy` if you count on the long ones.
- **Tasks start at once.** JobRunr [looks for jobs every 15 seconds](https://www.jobrunr.io/en/documentation/executor/),
  unless you have [Pro](https://www.jobrunr.io/en/documentation/executor/pro/instant-job-processing/). In Varde, a push wakes
  a worker.

## How the concepts map

| JobRunr | Varde |
|---|---|
| [`enqueue(() -> service.work(id))`](https://www.jobrunr.io/en/documentation/scheduler/enqueueing-jobs/) | `varde.push(WORK, id, payload)` |
| `JobRequest` and `JobRequestHandler` | A payload and its [`TopicHandler`](tasks.md#topics-and-handlers): the same split, so these are the easiest to move |
| [`schedule(instant, ...)`](https://www.jobrunr.io/en/documentation/scheduler/scheduling-jobs/) | `varde.topic(...).draft(id, payload).runAt(instant).push()` |
| `enqueue(stream, ...)` | [`varde.pushAll(...)`](tasks.md#pushing) |
| [`delete(jobId)`](https://www.jobrunr.io/en/documentation/scheduler/deleting-jobs/) | `varde.cancelPending(WORK, id)`, by your own id |
| [`@Job(retries = 2)`](https://www.jobrunr.io/en/documentation/executor/dealing-with-exceptions/) | `RetryPolicy.standard().attempts(3)`, which counts the first try too |
| A job in `FAILED` | A dead letter. Both stay until someone does something about them, and both can be started again in the dashboard |
| [`@Recurring(cron = ...)`](https://www.jobrunr.io/en/documentation/scheduler/recurring-jobs/) | [`RecurringSchedule.cron(...)`](schedules.md#recurring-schedules-varde-recurring), with the same five fields |
| Dynamic `scheduleRecurrently` per customer or tenant | [Dynamic and per-tenant schedules](schedules.md#dynamic-and-per-tenant-schedules), using `CronExpression` and `replace` |
| `@Recurring(interval = "PT10M")` | `RecurringSchedule.fixedRate(..., Duration.ofMinutes(10))` |
| [A recurring job never overlaps itself](https://www.jobrunr.io/en/documentation/scheduler/recurring-jobs/) | Give its handler `Ordering.SINGULAR`, if a run can take longer than the time to the next |
| [Runs missed while everything was down](https://www.jobrunr.io/en/documentation/scheduler/recurring-jobs/) are skipped | One run makes up for all that were missed |
| [Mutex](https://www.jobrunr.io/en/documentation/executor/pro/mutexes/) (Pro) | `Ordering.SINGULAR`, one at a time for each identifier |
| [Dynamic queues](https://www.jobrunr.io/en/documentation/executor/pro/dynamic-queues/) (Pro), so that one customer doesn't block the others | [`Ordering.FAIR`](tasks.md#fair-ordering) with `fairnessKey` |
| [Batches](https://www.jobrunr.io/en/documentation/scheduler/pro/batches/) (Pro) | [Batches](tasks.md#batches) |
| [Replacing a job](https://www.jobrunr.io/en/documentation/scheduler/pro/replace-jobs/) (Pro) | [`varde.replace(...)`](tasks.md#pushing) |
| [`background-job-server.worker-count`](https://www.jobrunr.io/en/documentation/configuration/spring/), shared by all jobs | `concurrency`, for each topic |

JobRunr also has things that Varde has not, such as other databases than Postgres and
[carbon aware scheduling](https://www.jobrunr.io/en/documentation/scheduler/recurring-jobs/).

## Before and after

A reminder three days after an order:

```java
// Before
class ReminderJobs {
    // ...
    @Job(name = "Remind %0", retries = 4)
    public void remind(String orderId, String email) {
        mails.sendReminder(new Reminder(orderId, email));
    }
}

@Transactional
public void placeOrder(Order order) {
    orders.save(order);
    jobScheduler.<ReminderJobs>schedule(Instant.now().plus(Duration.ofDays(3)),
        jobs -> jobs.remind(order.id(), order.email()));
}
```

```java
// After
record Reminder(String orderId, String email) {}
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
        options.retryPolicy(RetryPolicy.standard().attempts(5));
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
        .push();
}
```

A report every night:

```java
// Before
@Recurring(id = "nightly-report", cron = "0 3 * * *", zoneId = "Europe/Oslo")
@Job(name = "Nightly report")
public void nightlyReport() {
    reports.send();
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

1. **Add the Varde handler, and push new tasks to it.** Keep the old class and method, with the same name and parameters, and
   keep at least one node with `jobrunr.background-job-server.enabled=true`. JobRunr goes on with what it has.
2. **Move the schedules in the same release**, or the report is sent twice. Delete the whole `@Recurring` method, not only
   the annotation. JobRunr then [removes the recurring
   job](https://www.jobrunr.io/en/documentation/scheduler/recurring-jobs/) at the next start. But it has already queued the
   next run, and that one stays:
   - If the method is still there, the run is made, and Varde makes it too.
   - If the method is gone, the run ends as `FAILED`. Delete it in the dashboard.

   Recurring jobs that you registered in code, with `scheduleRecurrently`, are not removed. Call
   `BackgroundJob.deleteRecurringJob(id)`. A node of the old release that starts after this one brings a recurring job back,
   so roll out at a time when none is due.
3. **Wait until this returns nothing:**

   ```sql
   SELECT jobSignature, state, count(*), max(scheduledAt)
   FROM jobrunr_jobs
   WHERE state NOT IN ('SUCCEEDED', 'DELETED')
   GROUP BY jobSignature, state;
   ```

   Jobs in `FAILED` have used up their retries, and don't go away by themselves. Start them again in the dashboard, or delete
   them.
4. **Remove JobRunr**, the old jobs and the tables `jobrunr_*`.

**Jobs that are due in months** can't be moved in one transaction. Delete them in JobRunr first. Then find out from your own
tables what is due, such as reminders for the orders that are not paid, and push each one with a `dedupKey`. If that stops
halfway, you can run it again.

**If you have to go back** to the old release, the tasks in Varde stay where they are and wait for the new one.
