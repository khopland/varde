# Is Varde for you?

Varde fits when your application is written in Java, already uses Postgres, and has to do something reliably after a
transaction: send the mail, call the payment service, tell the next system.

## Choose Varde when

- a task and your own rows have to **commit together**, or not at all
- tasks of one customer or order must run **one at a time and in order**, while the others run in parallel
- one big customer must **not make the others wait**
- tasks call slow services, and must **not hold database connections** meanwhile
- you want one system to operate: your Postgres, which you already back up and watch

## Choose something else when

- **You don't use Postgres, or can't use Java 25.** [db-scheduler](https://github.com/kagkarlsson/db-scheduler) and
  [JobRunr](https://www.jobrunr.io) support many databases and older Java versions.
- **You want what others have relied on for years.** Varde is young: it is tested hard ([how](guarantees.md#how-this-is-checked)),
  but few have used it in production. db-scheduler has been around since 2015 and lists companies that use it.
- **You only need a few cron jobs.** db-scheduler, or Spring's `@Scheduled` with a lock such as
  [ShedLock](https://github.com/lukas-krecan/ShedLock), is less to learn.
- **Many services read the same events**, each at its own pace, or you keep events to read them again. That is a log, such as
  Kafka. Varde hands each task to one handler. [Feeds](feeds.md) publish events, but not at Kafka's scale.
- **Producers and consumers must not share a database**, or are written in different languages. Use a broker such as RabbitMQ or
  SQS. Varde can [read from both](feeds.md).
- **You run many more tasks than one Postgres can take.** The [benchmarks](benchmarks.md) show what a small one manages. Every
  task costs a few writes, so measure with your own payloads.
- **Long processes with a lot of logic are the main thing**, not a queue. [Temporal](https://temporal.io) and
  [DBOS](https://docs.dbos.dev) are built around that. Varde's [workflows](workflows.md) are experimental.

## Side by side

What the libraries' own pages said in December 2026. "Not found" means that those pages don't mention it. Tell us if something is
wrong or out of date.

| | Varde | db-scheduler | JobRunr | DBOS (Java) | River (Go) |
|---|---|---|---|---|---|
| Push in your own transaction | Yes | Yes | Paid edition | Through an SQL function | Yes |
| One task per key, in order | Yes | Not found | Not found | One at a time, order not promised | Paid edition |
| Limit per customer or key | Yes, shared fairly | Not found | Paid edition | Yes | Paid edition |
| Batch with a final task | Yes | Not found | Paid edition | With workflows | Paid edition |
| Rate limits | Yes | Not found | Paid edition | Yes | Not found |
| Workflows | Experimental | Chained by hand | Paid edition | Yes, its core | Paid edition |
| Dashboard | Yes | Not built in | Yes, more in the paid edition | Paid edition | Yes |
| Databases | Postgres 15+ | Many | Many | Postgres | Postgres, SQLite |
| First public | 2026 | 2015 | 2020 | 2025 | 2023 |

Sources: [db-scheduler](https://github.com/kagkarlsson/db-scheduler), [JobRunr](https://www.jobrunr.io/en/pricing/),
[DBOS queues](https://docs.dbos.dev/java/tutorials/queue-tutorial) and [pricing](https://www.dbos.dev/dbos-pricing),
[River](https://riverqueue.com/pro).

## Coming from another library

Nothing moves tasks over for you, and you don't need it: let both run side by side.

1. Add Varde next to what you have. It keeps to its own schema, `varde`.
2. Write a Varde handler that calls the same code as the old job.
3. Send new work to Varde. The old library finishes what it has.
4. Remove the old library when its tables are empty.

| There | Here |
|---|---|
| db-scheduler: `OneTimeTask` and its instance id | A `TopicHandler`; the id becomes the identifier. Add `dedupKey` if a second push with the id must be ignored |
| db-scheduler: `RecurringTask` | A [`RecurringSchedule`](tasks.md#recurring-schedules-varde-recurring) |
| db-scheduler: `FailureHandler` | A [`RetryPolicy`](tasks.md#decisions), and dead letters after the last attempt |
| JobRunr: a job is a lambda | A task is data for a handler, so a deploy never breaks what is queued because a method was renamed |
| JobRunr: `@Job(retries = n)` | `options.retryPolicy(RetryPolicy.standard().attempts(n + 1))`, which counts the first one too |
| JobRunr: `@Recurring` | A [`RecurringSchedule`](tasks.md#recurring-schedules-varde-recurring) |
| An outbox table with a poller | `varde.push(...)` in the same transaction, and no poller |
| `@Async`, `@TransactionalEventListener` | `varde.push(...)`, which survives a crash and is retried |
