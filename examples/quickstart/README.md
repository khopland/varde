# Quickstart

The application from the [front page](../../README.md#quick-start-spring-boot), ready to run: placing an order pushes a task in
the same transaction, a handler fulfills the order, and the next task sends the receipt.

You need Java 25, Maven and Docker. The application starts Postgres in Docker by itself:

```sh
cd examples/quickstart && mvn spring-boot:run
```

Then place an order and look at it:

```sh
curl localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId": "ord-1", "email": "ada@example.com", "amountCents": 4900}'
curl localhost:8080/orders/ord-1
```

The dashboard is at <http://localhost:8080/varde>. It lets anyone in, because `application.yml` sets `varde.ui.mode: dev`;
[Who may do what](../../docs/operations.md#who-may-do-what) says how to protect it.

`docker compose down -v` removes everything again.

## Where to look

- [`Topics`](src/main/java/com/example/quickstart/Topics.java): the queues
- [`OrderService`](src/main/java/com/example/quickstart/OrderService.java): the order and its task in one transaction
- [`OrdersHandler`](src/main/java/com/example/quickstart/OrdersHandler.java): writes to your tables when the task completes, and
  pushes the next task
- [`DailyReportHandler`](src/main/java/com/example/quickstart/DailyReportHandler.java): a cron schedule
- [`QuickstartTest`](src/test/java/com/example/quickstart/QuickstartTest.java): tests with `@VardeTest`, which brings its own
  Postgres and a clock to move, so they need no Docker

The [shop](../shop) is larger, with Prometheus, Grafana and things to break.
