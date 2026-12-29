# Varde without Spring

A program with a `main` method that signs up customers and sends each a welcome mail. The customer and the mail to send are
committed in one JDBC transaction. It uses `varde-core`, a HikariCP pool and Jackson, and no framework.

You need Java 25, Maven and Docker:

```sh
cd examples/plain-java
docker compose up -d --wait                # Postgres on port 5434
mvn package
java -jar target/plain-java.jar ada@example.com bob@example.com
```

It signs up both, sends their mails, starts a trial for each, and runs until you press Ctrl+C.

## Things to try

- **Start it twice**, in two terminals, with other addresses. The two share the work.
- **Kill it** with `kill -9`, right after a sign-up. The next start sends the mail, but maybe not at once: if the killed one had
  just taken the task, others leave it alone until its [lease](../../docs/configuration.md) has run out, after 30 seconds.
- **Remove the last line of `main`**, `Thread.currentThread().join()`. The program then ends right after the sign-up, before the
  mail is sent: Varde runs on virtual threads, and they don't keep a program alive. The mail is not lost, and the next start
  sends it. A program with a web server keeps running by itself.

`docker compose down -v` removes everything again.

## Where to look

- [`PlainJava`](src/main/java/com/example/plain/PlainJava.java): sets up Varde, and stops it properly
- [`Signups`](src/main/java/com/example/plain/Signups.java): a push in your own transaction, with `varde.on(connection)`
- [`WelcomeMail`](src/main/java/com/example/plain/WelcomeMail.java): a handler that writes to your tables when its task completes
- [`Trial`](src/main/java/com/example/plain/Trial.java): a task that waits two weeks for a payment, and `Signups.pay`, which
  signals it in your own transaction
- [`PlainJavaTest`](src/test/java/com/example/plain/PlainJavaTest.java): tests with `VardeExtension`, which brings its own Postgres
