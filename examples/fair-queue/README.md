# A fair queue for many customers

Customers order reports that take a while to render. One of them orders hundreds, and the others still get theirs at once: the
topic is [`FAIR`](../../docs/tasks.md#fair-ordering), so its workers are shared between customers, and one customer gets at most
four at a time.

You need Java 25, Maven and Docker. Build Varde once, as the example uses the version in this repository, and start it. It starts
Postgres in Docker by itself:

```sh
mvn install -DskipTests                    # in the root of the repository
cd examples/fair-queue && mvn spring-boot:run
```

Then let one customer order 300 reports, and another one a single report:

```sh
curl -X POST 'localhost:8080/reports/acme?count=300'
curl -X POST localhost:8080/reports/ada
curl localhost:8080/reports
```

The last call shows how far each customer has come, and the longest any of their reports has taken. Ada waits 0.3 seconds, most of
which is the rendering. Acme's last report is ready after about 20 seconds.

## Things to try

- **Make it unfair.** In [`Reports`](src/main/java/com/example/fair/Reports.java), use `Ordering.FIFO`, remove
  `maxConcurrencyPerKey`, and add `settingsVersion(1)`, as the ordering is
  [stored in the database](../../docs/tasks.md#options). Order the same again: now Ada waits 10 seconds for all of Acme's reports.
- **Start another one** with `mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081`. Two nodes have room for 16
  reports, but Acme still gets four at a time.
- **Remove `maxConcurrencyPerKey`**, also with a new `settingsVersion`. Acme then gets all workers for as long as nobody else
  needs them.

`docker compose down -v` removes everything again.

## Where to look

- [`Reports`](src/main/java/com/example/fair/Reports.java): the topic, its limits, and the customer as `fairnessKey`
- [`ReportController`](src/main/java/com/example/fair/ReportController.java): hundreds of rows and their tasks in one transaction
- [`FairQueueTest`](src/test/java/com/example/fair/FairQueueTest.java): a test of what one claim takes, and of the limit
