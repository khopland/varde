package io.github.khopland.varde.engine;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Reflection-based inspection of a {@link DataSource} without a compile-time dependency on HikariCP:
 * reads the maximum pool size and direct JDBC connection parameters so {@link WakeUpBus} can hold
 * its long-lived {@code LISTEN} session outside the application's pool.
 */
final class PoolInfo {

    private static final String HIKARI = "com.zaxxer.hikari.HikariDataSource";

    /** A new connection to Postgres takes some milliseconds. */
    private static final Duration ANSWER = Duration.ofSeconds(3);

    private PoolInfo() {}

    /** Maximum pool size if the {@link DataSource} is a HikariCP pool that reports it. */
    static OptionalInt maximumSize(DataSource dataSource) {
        return hikari(dataSource).map(pool -> {
            Object size = call(pool, "getMaximumPoolSize");
            return size instanceof Integer value && value > 0 ? OptionalInt.of(value) : OptionalInt.empty();
        }).orElse(OptionalInt.empty());
    }

    /** Whether the {@link DataSource} may open one more connection, so that a call which waits for one waits for Postgres. */
    static boolean hasRoom(DataSource dataSource) {
        if (unpooled(dataSource)) {
            return true;
        }
        int most = maximumSize(dataSource).orElse(0);
        return hikari(dataSource).map(pool -> call(pool, "getHikariPoolMXBean")).map(now -> call(now, "getTotalConnections"))
            .map(open -> (Integer) open < most).orElse(false);
    }

    /** How a HikariCP pool is used now, in words; empty for any other {@link DataSource}. */
    static Optional<String> usage(DataSource dataSource) {
        return hikari(dataSource).map(pool -> {
            Object now = call(pool, "getHikariPoolMXBean");
            Object active = now != null ? call(now, "getActiveConnections") : null;
            Object waiting = now != null ? call(now, "getThreadsAwaitingConnection") : null;
            return "The pool has at most " + call(pool, "getMaximumPoolSize") + " connections"
                + (active != null && waiting != null ? ", of which " + active + " are in use now while " + waiting + " callers wait" : "");
        });
    }

    /** Direct JDBC coordinates for opening a physical connection outside the pool. */
    record Direct(String url, Properties properties) {}

    static Optional<Direct> direct(DataSource dataSource) {
        return hikari(dataSource).flatMap(pool -> {
            if (!(call(pool, "getJdbcUrl") instanceof String url) || url.isBlank()) {
                return Optional.empty();
            }
            Properties properties = new Properties();
            if (call(pool, "getDataSourceProperties") instanceof Properties extra) {
                properties.putAll(extra);
            }
            if (call(pool, "getUsername") instanceof String user) {
                properties.setProperty("user", user);
            }
            if (call(pool, "getPassword") instanceof String password) {
                properties.setProperty("password", password);
            }
            return Optional.of(new Direct(url, properties));
        });
    }

    /**
     * Asks Postgres for a connection outside the pool. Returns why there is no answer, or null if there is one, even if that is
     * that this node may not connect, or if the {@link DataSource} doesn't tell where Postgres is.
     */
    static @Nullable SQLException silence(DataSource dataSource) {
        Direct direct = direct(dataSource).orElse(null);
        if (direct == null) {
            return null;
        }
        String seconds = Long.toString(ANSWER.toSeconds());
        direct.properties.setProperty("loginTimeout", seconds);
        CompletableFuture<@Nullable SQLException> asked = new CompletableFuture<>();
        Thread.ofVirtual().name("varde-ask").start(() -> { // the URL may have a longer timeout of its own
            try (Connection _ = DriverManager.getConnection(direct.url, direct.properties)) {
                asked.complete(null);
            } catch (SQLException e) {
                String state = e.getSQLState();
                asked.complete(state != null && (state.startsWith("08") || state.equals("57P03")) ? e : null);
            } catch (RuntimeException e) {
                asked.complete(null);
            }
        });
        return asked.completeOnTimeout(new SQLException("no new connection within " + seconds + " s"), ANSWER.toMillis(), TimeUnit.MILLISECONDS)
            .join();
    }

    /** True if the {@link DataSource} opens a fresh physical connection per call (no pool slot consumed). */
    static boolean unpooled(DataSource dataSource) {
        String name = dataSource.getClass().getName();
        return name.equals("org.postgresql.ds.PGSimpleDataSource")
            || name.equals("org.springframework.jdbc.datasource.DriverManagerDataSource")
            || name.equals("org.springframework.jdbc.datasource.SimpleDriverDataSource");
    }

    private static Optional<Object> hikari(DataSource dataSource) {
        try {
            ClassLoader cl = dataSource.getClass().getClassLoader();
            Class<?> type = Class.forName(HIKARI, false, cl);
            return dataSource.isWrapperFor(type) ? Optional.of(dataSource.unwrap(type)) : Optional.empty();
        } catch (ClassNotFoundException | SQLException | LinkageError e) {
            return Optional.empty();
        }
    }

    private static @Nullable Object call(Object target, String method) {
        try {
            Method getter = target.getClass().getMethod(method);
            return getter.invoke(target);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }
}
