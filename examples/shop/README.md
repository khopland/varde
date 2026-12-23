# A shop on Varde

A Spring Boot application to run, look at and break. An order is a [workflow](../../docs/workflows.md): it takes a piece from
the stock, charges the customer at a payment provider that is away one time in five, waits for the warehouse, and sends a
mail. If the card is declined, the piece goes back.

You need Java 25, Maven and Docker. Build Varde once, as the example uses the version in this repository, and start the
shop. It starts Postgres, Prometheus and Grafana in Docker by itself:

```sh
mvn install -DskipTests                    # in the root of the repository
cd examples/shop && mvn spring-boot:run
```

Then place an order, or a thousand:

```sh
curl localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"product": "kettle", "email": "ada@example.com", "cents": 4900}'
curl -X POST 'localhost:8080/orders/many?count=1000'
curl localhost:8080/orders/<id>
```

| Look at | Where |
|---|---|
| The dashboard: topics, tasks, workflow runs and their steps | <http://localhost:8085>, with the token `demo` |
| The [feed](../../docs/feeds.md#publishing-a-feed) of shipped orders, for other systems | <http://localhost:8080/feeds/shipped-orders> |
| Grafana with [Varde's dashboard](../../monitoring/grafana-dashboard.json) | <http://localhost:3000> |
| Prometheus with [Varde's alerts](../../monitoring/prometheus-alerts.yml) | <http://localhost:9090/alerts> |

## Things to try

- **Kill it.** Place a thousand orders, `kill -9` the Java process and start it again. The orders go on where they were. The
  number of `SHIPPED` orders is still the number of pieces that have left the stock:

  ```sh
  docker compose exec postgres psql -U shop -c "SELECT status, count(*) FROM orders GROUP BY status" -c "SELECT * FROM stock"
  ```

- **Start another one**, with `mvn spring-boot:run -Dspring-boot.run.arguments="--server.port=8081 --varde.ui.port=8086"`.
  The two share the work, and the sales report still runs once a minute.
- **Stop Postgres** with `docker compose restart postgres`, while orders are being handled.
- **Buy the last lamp twice** with `"product": "last-lamp"`. The second order is refused.
- **Cancel an order** with `curl -X POST localhost:8080/orders/<id>/cancel`, right after you have placed it.

`docker compose down -v` removes everything again.

## As a native image

With a GraalVM for Java 25 as `JAVA_HOME`, `mvn -Pnative -DskipTests native:compile` makes one in some minutes. It doesn't start
Docker by itself, so do that first:

```sh
docker compose up -d
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5433/shop SPRING_DATASOURCE_USERNAME=shop SPRING_DATASOURCE_PASSWORD=shop \
  target/varde-shop
```

## Where to look

- [`OrderFlowConfiguration`](src/main/java/com/example/shop/OrderFlowConfiguration.java): the steps of an order, with retries,
  timeouts and how each step is undone
- [`OrderController`](src/main/java/com/example/shop/OrderController.java): an order and its workflow in one transaction
- [`Warehouse`](src/main/java/com/example/shop/Warehouse.java): a topic that works on one piece of each product at a time
- [`ShippedOrders`](src/main/java/com/example/shop/ShippedOrders.java): a feed, and
  [`ShippedOrdersConfiguration`](src/main/java/com/example/shop/ShippedOrdersConfiguration.java) for where it goes
- [`SalesReport`](src/main/java/com/example/shop/SalesReport.java): a schedule
- [`ShopTest`](src/test/java/com/example/shop/ShopTest.java): tests with a clock that they move themselves

The [quickstart](../quickstart) is smaller, and shows topics without workflows.
