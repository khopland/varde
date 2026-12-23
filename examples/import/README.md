# An import with a task at the end

Uploads a file of products, one line each. Every line is a task, all in one [batch](../../docs/tasks.md#batches). When the last
line has finished, one more task runs and removes the products that were not in the file. It must not run a line too early, and
not at all if a line could not be read.

You need Java 25, Maven and Docker. Build Varde once, as the example uses the version in this repository, and start it. It starts
Postgres in Docker by itself:

```sh
mvn install -DskipTests                    # in the root of the repository
cd examples/import && mvn spring-boot:run
```

Then make a file with 100,000 products and upload it:

```sh
seq 1 100000 | awk '{print "sku-" $1 ";Product " $1 ";" $1 % 5000}' > products.csv
curl localhost:8080/imports -H 'Content-Type: text/csv' --data-binary @products.csv
curl localhost:8080/imports/1
```

The first call answers when the file is queued, and the second shows how many lines have finished. The dashboard is on
<http://localhost:8085>, with the token `demo`.

## Things to try

- **Upload less.** `head -99000 products.csv` leaves out a thousand products. They are removed, as the log says.
- **Break a line**, with `(cat products.csv; echo 'sku-1;No price;') | curl ... --data-binary @-`. Nothing is removed. The line is
  a dead letter in the dashboard, with the reason.
- **Interrupt an upload** with `curl --limit-rate 100K` and Ctrl+C. The batch is cancelled, and nothing is removed.
- **Kill it** with `kill -9` during a large import. The next start finishes what was queued, within half a minute also the lines
  that the killed one was working on. The rest of the file never came, so the batch stays open: cancel it in the dashboard, and
  upload the file again.

`docker compose down -v` removes everything again.

## Where to look

- [`ImportController`](src/main/java/com/example/imports/ImportController.java): opens the batch, adds the lines a thousand at a
  time, and seals it
- [`ProductLines`](src/main/java/com/example/imports/ProductLines.java): a [pipeline](../../docs/pipelines.md) that saves up to 500
  products with one round trip, in the transaction that finishes their tasks
- [`ImportDone`](src/main/java/com/example/imports/ImportDone.java): the task at the end, which reads how the lines ended
- [`ImportTest`](src/test/java/com/example/imports/ImportTest.java): among others, an upload that breaks halfway
