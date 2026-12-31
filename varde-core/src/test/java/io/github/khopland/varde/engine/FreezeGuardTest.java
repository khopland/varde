package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** HikariCP can keep every virtual thread from running, which takes a JVM with one CPU to show for sure. */
class FreezeGuardTest {

    /** @param wrapped by one that takes a connection from the pool when it is first used, as Spring's proxies do */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void tasksGoOnAfterAnInterruptedThreadGaveAConnectionBack(boolean wrapped, @TempDir Path dir) throws Exception {
        Path log = dir.resolve("log");
        try (HikariDataSource ds = TestDb.create(1)) {
            Process node = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=1", "-Djdk.virtualThreadScheduler.maxPoolSize=1",
                "-cp", System.getProperty("java.class.path"), OneCpu.class.getName(), ds.getJdbcUrl(), String.valueOf(wrapped))
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
            try {
                assertThat(node.waitFor(60, TimeUnit.SECONDS)).as("The node ends").isTrue();
            } finally {
                node.destroyForcibly();
            }
        }
        assertThat(log).content().contains("The next task ran").contains("No virtual thread could run");
    }

    /** A node on one CPU, with a pool of its own for heartbeats, as Spring gives it. */
    static final class OneCpu {

        private static final TopicRef<String> MAIL = TopicRef.of("mail", String.class);

        /** More than threads that can wait for one here. */
        private static final int CONNECTIONS = 12;

        private OneCpu() {}

        public static void main(String[] args) throws Exception {
            CountDownLatch done = new CountDownLatch(1);
            CompletableFuture<Varde> node = new CompletableFuture<>();
            try (HikariDataSource ds = pool(args[0]); HikariDataSource heartbeats = pool(args[0]);
                 Varde varde = Varde.builder(Boolean.parseBoolean(args[1]) ? lazy(ds) : ds)
                     .heartbeatDataSource(heartbeats).migrateSchema(false)
                     .topic(MAIL, options -> options.pollInterval(Duration.ofMillis(20)), task -> {
                         if (task.identifier().equals("freezes")) {
                             freeze(ds, node.join());
                         } else {
                             done.countDown();
                         }
                         return Decision.success();
                     }).build()) {
                varde.start();
                node.complete(varde);
                varde.push(MAIL, "freezes", "x");
                boolean ran = done.await(10, TimeUnit.SECONDS);
                System.out.println(ran ? "The next task ran" : "The next task never ran");
                if (!ran) {
                    Runtime.getRuntime().halt(1); // a frozen node can't be closed
                }
            }
        }

        private static HikariDataSource pool(String url) {
            HikariDataSource pool = new HikariDataSource();
            pool.setJdbcUrl(url);
            pool.setUsername("postgres");
            pool.setPassword("");
            pool.setMaximumPoolSize(CONNECTIONS);
            return pool;
        }

        private static DataSource lazy(HikariDataSource pool) {
            return proxy(DataSource.class, (method, args) -> {
                if (!method.getName().equals("getConnection")) {
                    return method.invoke(pool, args);
                }
                AtomicReference<Connection> taken = new AtomicReference<>();
                return proxy(Connection.class, (call, values) -> {
                    if (taken.get() == null) {
                        if (call.getName().equals("close")) {
                            return null;
                        }
                        taken.set(pool.getConnection());
                    }
                    return call.invoke(taken.get(), values);
                });
            });
        }

        private interface Call {
            Object on(Method method, Object[] args) throws ReflectiveOperationException, SQLException;
        }

        private static <T> T proxy(Class<T> type, Call call) {
            ClassLoader loader = OneCpu.class.getClassLoader(); // which knows HikariCP, as those of real wrappers do
            return type.cast(Proxy.newProxyInstance(loader, new Class<?>[] {type}, (_, method, args) -> {
                try {
                    return call.on(method, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            }));
        }

        /**
         * Takes all connections, and gives them back without a pause while this thread is interrupted. Those that wait are given
         * the first ones. They can't run before the next is back, and that waits for them. The last comes back later, when the
         * guard has taken the others and gives them back.
         */
        private static void freeze(HikariDataSource ds, Varde varde) throws Exception {
            List<Connection> all = new ArrayList<>();
            for (int i = 0; i < CONNECTIONS; i++) {
                all.add(ds.getConnection());
            }
            Thread waits = Thread.startVirtualThread(() -> {
                try (Connection connection = ds.getConnection()) {
                    connection.isValid(1);
                } catch (SQLException e) {
                    throw new AssertionError(e);
                }
            });
            TestDb.await(() -> ds.getHikariPoolMXBean().getThreadsAwaitingConnection() > 0); // Varde's own can wait too
            varde.on(all.getFirst()).push(MAIL, "next", "x"); // no connection is left to claim it with
            Thread.currentThread().interrupt();
            for (Connection connection : all.subList(1, CONNECTIONS)) {
                connection.close();
            }
            long later = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
            while (System.nanoTime() < later) {
                Thread.onSpinWait(); // a pause would let the others run
            }
            all.getFirst().close();
            Thread.interrupted();
            waits.join();
        }
    }
}
