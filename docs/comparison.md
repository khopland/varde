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
- **You already have Kafka, and only want events in it reliably.** See [outboxes](#outboxes) below.
- **You want what others have relied on for years.** Varde is young: it is tested hard ([how](guarantees.md#how-this-is-checked)),
  but few have used it in production. db-scheduler has been around since 2015 and lists companies that use it.
- **You only need a few cron jobs.** db-scheduler, or Spring's `@Scheduled` with a lock such as
  [ShedLock](https://github.com/lukas-krecan/ShedLock), is less to learn.
- **Many services read the same events**, each at its own pace, or you keep events to read them again. That is a log, such as
  Kafka, or [Tidemark](https://github.com/khopland/tidemark), which has published feeds in Postgres,
  but not at Kafka's scale. Varde hands each task to one handler.
- **Producers and consumers must not share a database**, or are written in different languages. Use a broker such as RabbitMQ or
  SQS. If they can share a Postgres, [River](https://riverqueue.com) has clients for Go,
  Java, Ruby, Rust and TypeScript that work on the same jobs.
- **You run many more tasks than one Postgres can take.** The [benchmarks](benchmarks.md) show what a small one manages. Every
  task costs a few writes, so measure with your own payloads.
- **Long processes with a lot of logic are the main thing**, not a queue. [Temporal](https://temporal.io) and
  [DBOS](https://docs.dbos.dev) are built around that. Varde has tasks that [push the next one](tasks.md#follow-up-tasks),
  [steps that run once](long-tasks.md#steps-that-run-once) and [signals to wait for](long-tasks.md#wait-for-a-signal), and nothing beyond that.

## Side by side

What the libraries' own pages said in December 2026. "Not found" means that those pages don't mention it. Tell us if something is
wrong or out of date.

| | Varde | db-scheduler | JobRunr | DBOS (Java) | River (Go, Java and others) |
|---|---|---|---|---|---|
| Push in your own transaction | Yes | Yes | Paid edition | Through an SQL function | Yes |
| One task per key, in order | Yes | Not found | Not found | One at a time, order not promised | Paid edition |
| Limit per customer or key | Yes, shared fairly | Not found | Paid edition | Yes | Paid edition |
| Batch with a final task | Yes | Not found | Paid edition | With workflows | Paid edition |
| Rate limits | Yes | Not found | Paid edition | Yes | Not found |
| Workflows | Chained by hand | Chained by hand | Paid edition | Yes, its core | Paid edition |
| Dashboard | Yes | Not built in | Yes, more in the paid edition | Paid edition | Yes |
| Databases | Postgres 15+ | Many | Many | Postgres | Postgres, SQLite |
| First public | 2026 | 2015 | 2020 | 2025 | 2023 |

Sources: [db-scheduler](https://github.com/kagkarlsson/db-scheduler), [JobRunr](https://www.jobrunr.io/en/pricing/),
[DBOS queues](https://docs.dbos.dev/java/tutorials/queue-tutorial) and [pricing](https://www.dbos.dev/dbos-pricing),
[River](https://riverqueue.com/pro) and its [Java client](https://riverqueue.com/docs/java), which came in October 2026 and needs
Java 21. River's pages don't list Java among the languages of its paid edition.

## Outboxes

Two other ways to do something after a transaction are not queues, but are often weighed against one.

| | Varde | [Spring Modulith's events](https://docs.spring.io/spring-modulith/reference/events.html) | Outbox table and [Debezium](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html) |
|---|---|---|---|
| Commits with your rows | Yes | Yes | Yes |
| Who does the work | A handler, on any node | A listener, after the commit | Consumers of Kafka, in any language |
| After a failure | Retried with a delay, then a dead letter | It is marked as failed. You send it again, at a restart or from a job of your own | Up to each consumer |
| Order for one key | Yes, `SINGULAR` | Not by key. Events to a broker can be sent one at a time | Within a Kafka partition, by `aggregateid` |
| To see and fix it | Dashboard, `VardeAdmin` | `IncompleteEventPublications` and `FailedEventPublications`, in code | The tools of Kafka and Debezium |
| What you run | Your Postgres | Your database: JPA, JDBC, MongoDB or Neo4j | Kafka and a connector, with `wal_level=logical` |
| Watch out for | A few writes for each task | Finished events stay in the table unless you change the completion mode | A connector that is down makes Postgres keep WAL, which can fill the disk |

- **Spring Modulith** fits when the listeners are modules of the same application, and failures are rare enough to look at by hand.
  Its events can also go on to Kafka, AMQP or JMS, and since 2.1 through an outbox library or JobRunr. The two get along: let a listener push a task when its work needs retries.
- **Debezium** fits when other systems need the events, and somebody runs Kafka already.

The pages are those of Spring Modulith 2.2 and Debezium 3.8, in December 2026.

## Why Java 25 and Postgres 15

- **Java 25** is the first version where `ScopedValue` is final. Varde uses it to know which task a push belongs to, and the
  threads that a handler starts.
- **Postgres 15** is the oldest version that Varde starts on. The tests run on 15 to 19.

## Coming from another library

Nothing moves tasks over for you, and you rarely need it: let both run side by side.

1. Add Varde next to what you have. It keeps to its own schema, `varde`.
2. Write a Varde handler that calls the same code as the old job.
3. Send new work to Varde. The old library finishes what it has.
4. Remove the old library when its tables are empty.

Each library has a trap or two on the way, mostly in its recurring jobs. These guides have them, with how the concepts map, and
code before and after:

- [Moving from db-scheduler](from-db-scheduler.md)
- [Moving from JobRunr](from-jobrunr.md)
- [Moving from Quartz](from-quartz.md)

And if you have no library today:

| There | Here |
|---|---|
| An outbox table with a poller | `varde.push(...)` in the same transaction, and no poller |
| `@Async`, `@TransactionalEventListener` | `varde.push(...)`, which survives a crash and is retried |
