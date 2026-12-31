package io.github.khopland.varde.engine;

import io.github.khopland.varde.extension.PoolUsage;
import java.lang.reflect.Method;
import java.security.Principal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;

/**
 * Reflection-based inspection of a {@link DataSource} without a compile-time dependency on HikariCP or Agroal, the pool of
 * Quarkus: reads the maximum pool size and direct JDBC connection parameters so {@link WakeUpBus} can hold
 * its long-lived {@code LISTEN} session outside the application's pool.
 */
final class PoolInfo {

    private static final String HIKARI = "com.zaxxer.hikari.HikariDataSource";
    private static final String AGROAL = "io.agroal.api.AgroalDataSource";
    private static final String AGROAL_CONFIGURATION = "io.agroal.api.configuration.Agroal";

    /** A new connection to Postgres takes some milliseconds. */
    private static final Duration ANSWER = Duration.ofSeconds(3);

    private PoolInfo() {}

    /** Maximum pool size if the {@link DataSource} is a HikariCP or Agroal pool that reports it. */
    static OptionalInt maximumSize(DataSource dataSource) {
        Object size = hikari(dataSource).map(pool -> call(pool, "getMaximumPoolSize"))
            .or(() -> agroal(dataSource).map(PoolInfo::agroalPool).map(pool -> agroalCall("ConnectionPoolConfiguration", pool, "maxSize")))
            .orElse(null);
        return size instanceof Integer value && value > 0 ? OptionalInt.of(value) : OptionalInt.empty();
    }

    /** Whether the {@link DataSource} may open one more connection, so that a call which waits for one waits for Postgres. */
    static boolean hasRoom(DataSource dataSource) {
        if (unpooled(dataSource)) {
            return true;
        }
        int most = maximumSize(dataSource).orElse(0);
        return use(dataSource).map(use -> use.open < most).orElse(false);
    }

    /** How a HikariCP or Agroal pool is used now, in words; empty for any other {@link DataSource}. */
    static Optional<String> usage(DataSource dataSource) {
        OptionalInt most = maximumSize(dataSource);
        return most.isEmpty() ? Optional.empty() : Optional.of("The pool has at most " + most.getAsInt() + " connections"
            + use(dataSource).map(use -> ", of which " + use.active + " are in use now while " + use.waiting + " callers wait").orElse(""));
    }

    record Use(long open, long active, long waiting) {
        /** Empty unless all of them are numbers; Agroal's are zero while its metrics are off, which says nothing. */
        static Optional<Use> of(@Nullable Object open, @Nullable Object active, @Nullable Object waiting) {
            return open instanceof Number all && active instanceof Number busy && waiting instanceof Number queue
                ? Optional.of(new Use(all.longValue(), busy.longValue(), queue.longValue())) : Optional.empty();
        }
    }

    /** Window over which recent connection wait spikes are surfaced in {@link PoolUsage}. */
    static final Duration POOL_WAIT_WINDOW = Duration.ofSeconds(5);

    private enum PoolKind { HIKARI, AGROAL, UNSUPPORTED }

    private enum ProbeResult { FOUND, NOT_MATCHED, FAILED }

    private static final WeakHashMap<DataSource, PoolKind> KIND_CACHE = new WeakHashMap<>();

    private static PoolKind detectKind(DataSource dataSource) {
        synchronized (KIND_CACHE) {
            PoolKind cached = KIND_CACHE.get(dataSource);
            if (cached != null) {
                return cached;
            }
        }
        if (unpooled(dataSource)) {
            cacheKind(dataSource, PoolKind.UNSUPPORTED);
            return PoolKind.UNSUPPORTED;
        }
        ProbeResult hikariProbe = probePool(dataSource, HIKARI);
        if (hikariProbe == ProbeResult.FOUND) {
            cacheKind(dataSource, PoolKind.HIKARI);
            return PoolKind.HIKARI;
        }
        ProbeResult agroalProbe = probePool(dataSource, AGROAL);
        if (agroalProbe == ProbeResult.FOUND) {
            cacheKind(dataSource, PoolKind.AGROAL);
            return PoolKind.AGROAL;
        }
        // Only cache UNSUPPORTED when both probes definitively did not match; transient unwrap failures retry next call
        if (hikariProbe == ProbeResult.NOT_MATCHED && agroalProbe == ProbeResult.NOT_MATCHED) {
            cacheKind(dataSource, PoolKind.UNSUPPORTED);
        }
        return PoolKind.UNSUPPORTED;
    }

    private static void cacheKind(DataSource dataSource, PoolKind kind) {
        synchronized (KIND_CACHE) {
            KIND_CACHE.put(dataSource, kind);
        }
    }

    private static ProbeResult probePool(DataSource dataSource, String name) {
        try {
            ClassLoader cl = dataSource.getClass().getClassLoader();
            Class<?> type = Class.forName(name, false, cl);
            return dataSource.isWrapperFor(type) ? ProbeResult.FOUND : ProbeResult.NOT_MATCHED;
        } catch (ClassNotFoundException | LinkageError e) {
            return ProbeResult.NOT_MATCHED;
        } catch (SQLException | RuntimeException e) {
            return ProbeResult.FAILED;
        }
    }

    /**
     * Read-only snapshot of pool utilization and recent wait pressure for extensions, or empty when
     * the {@link DataSource} is unpooled or does not expose pool metrics.
     */
    static Optional<PoolUsage> snapshot(DataSource dataSource, ConnectionWaits waits) {
        if (detectKind(dataSource) == PoolKind.UNSUPPORTED) {
            return Optional.empty();
        }
        OptionalInt most = maximumSize(dataSource);
        if (most.isEmpty()) {
            return Optional.empty();
        }
        return use(dataSource).map(u -> PoolUsage.of(
            most.getAsInt(),
            (int) Math.clamp(u.open(), 0L, Integer.MAX_VALUE),
            (int) Math.clamp(u.active(), 0L, Integer.MAX_VALUE),
            (int) Math.clamp(u.waiting(), 0L, Integer.MAX_VALUE),
            waits.longestWaitWithin(POOL_WAIT_WINDOW)
        ));
    }

    static Optional<Use> use(DataSource dataSource) {
        return hikari(dataSource).map(pool -> call(pool, "getHikariPoolMXBean")).flatMap(now -> Use.of(call(now, "getTotalConnections"),
                call(now, "getActiveConnections"), call(now, "getThreadsAwaitingConnection")))
            .or(() -> agroal(dataSource).filter(PoolInfo::agroalMeasures).map(pool -> call(AGROAL, pool, "getMetrics")).flatMap(now -> {
                Object active = call(AGROAL + "Metrics", now, "activeCount");
                Object idle = call(AGROAL + "Metrics", now, "availableCount");
                Object open = active instanceof Long busy && idle instanceof Long rest ? (Object) (busy + rest) : null;
                return Use.of(open, active, call(AGROAL + "Metrics", now, "awaitingCount"));
            }));
    }

    /** Direct JDBC coordinates for opening a physical connection outside the pool. */
    record Direct(String url, Properties properties) {}

    static Optional<Direct> direct(DataSource dataSource) {
        return hikari(dataSource).flatMap(pool -> direct(call(pool, "getJdbcUrl"), call(pool, "getDataSourceProperties"),
                call(pool, "getUsername"), call(pool, "getPassword")))
            .or(() -> agroal(dataSource).flatMap(PoolInfo::agroalDirect));
    }

    private static Optional<Direct> direct(
        @Nullable Object url, @Nullable Object extra, @Nullable Object user, @Nullable Object password
    ) {
        if (!(url instanceof String address) || address.isBlank()) {
            return Optional.empty();
        }
        Properties properties = new Properties();
        if (extra instanceof Properties more) {
            properties.putAll(more);
        }
        if (user instanceof String name) {
            properties.setProperty("user", name);
        }
        if (password instanceof String secret) {
            properties.setProperty("password", secret);
        }
        return Optional.of(new Direct(address, properties));
    }

    /** Empty also if the credentials are of a kind that only Agroal can turn into a password, such as a token that expires. */
    private static Optional<Direct> agroalDirect(Object pool) {
        Object factory = agroalCall("ConnectionPoolConfiguration", agroalPool(pool), "connectionFactoryConfiguration");
        Object password = null;
        if (agroalCall("ConnectionFactoryConfiguration", factory, "credentials") instanceof Collection<?> credentials) {
            for (Object credential : credentials) {
                password = call(credential, "getWord");
                if (password == null) {
                    return Optional.empty();
                }
            }
        }
        Object user = agroalCall("ConnectionFactoryConfiguration", factory, "principal") instanceof Principal principal ? principal.getName() : null;
        return direct(agroalCall("ConnectionFactoryConfiguration", factory, "jdbcUrl"),
            agroalCall("ConnectionFactoryConfiguration", factory, "jdbcProperties"), user, password);
    }

    private static boolean agroalMeasures(Object pool) {
        return Boolean.TRUE.equals(agroalCall("DataSourceConfiguration", call(AGROAL, pool, "getConfiguration"), "metricsEnabled"));
    }

    private static @Nullable Object agroalPool(Object pool) {
        return agroalCall("DataSourceConfiguration", call(AGROAL, pool, "getConfiguration"), "connectionPoolConfiguration");
    }

    private static @Nullable Object agroalCall(String type, @Nullable Object target, String method) {
        return target == null ? null : call(AGROAL_CONFIGURATION + type, target, method);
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

    /** The HikariCP pool itself, without what wraps it. A wrapper may hand out connections that it hasn't taken from the pool yet. */
    static Optional<DataSource> hikariPool(DataSource dataSource) {
        return hikari(dataSource).map(DataSource.class::cast);
    }

    private static Optional<Object> hikari(DataSource dataSource) {
        return pool(dataSource, HIKARI);
    }

    private static Optional<Object> agroal(DataSource dataSource) {
        return pool(dataSource, AGROAL);
    }

    private static Optional<Object> pool(DataSource dataSource, String name) {
        try {
            ClassLoader cl = dataSource.getClass().getClassLoader();
            Class<?> type = Class.forName(name, false, cl);
            return dataSource.isWrapperFor(type) ? Optional.of(dataSource.unwrap(type)) : Optional.empty();
        } catch (ClassNotFoundException | SQLException | LinkageError e) {
            return Optional.empty();
        }
    }

    private static @Nullable Object call(Object target, String method) {
        return call(target.getClass(), target, method);
    }

    /** Calls a method through the interface that declares it, since the class behind it may not be public. */
    private static @Nullable Object call(String type, Object target, String method) {
        try {
            return call(Class.forName(type, false, target.getClass().getClassLoader()), target, method);
        } catch (ClassNotFoundException | LinkageError e) {
            return null;
        }
    }

    private static @Nullable Object call(Class<?> type, Object target, String method) {
        try {
            Method getter = type.getMethod(method);
            return getter.invoke(target);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }
}
