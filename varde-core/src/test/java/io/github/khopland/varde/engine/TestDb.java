package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.SchemaMigrator;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** One Postgres server for all test classes in this JVM, with a database for each. */
public final class TestDb {

    static final TypeRef<String> STRING = TypeRef.of(String.class);
    private static final AtomicInteger DATABASES = new AtomicInteger();
    private static final String TEMPLATE = "migrated";
    private static EmbeddedPostgres server;
    private static boolean migrated;

    private TestDb() {}

    /** A pool on a new database that has Varde's schema. */
    public static synchronized HikariDataSource create(int poolSize) throws SQLException, IOException {
        if (!migrated) {
            try (HikariDataSource ds = createFrom("template1", TEMPLATE, 1)) {
                SchemaMigrator.migrate(ds);
            }
            migrated = true;
        }
        return createFrom(TEMPLATE, "test" + DATABASES.incrementAndGet(), poolSize);
    }

    public static synchronized HikariDataSource createEmpty(int poolSize) throws SQLException, IOException {
        return createFrom("template1", "test" + DATABASES.incrementAndGet(), poolSize);
    }

    /** A new pool instead of {@code ds}. In its sessions a commit waits for the disk, unlike elsewhere on the server. */
    static HikariDataSource waitingForTheDisk(HikariDataSource ds) {
        HikariConfig config = new HikariConfig();
        ds.copyStateTo(config);
        ds.close();
        config.setConnectionInitSql("SET synchronous_commit = on");
        return new HikariDataSource(config);
    }

    /**
     * A server of the test's own, for what reaches beyond one database, such as roles. It asks the server for its name, as
     * another test run may have taken the port meanwhile, and the embedded Postgres would use that one's server without a word.
     */
    public static EmbeddedPostgres startServer() throws IOException {
        for (int attempt = 1; ; attempt++) {
            String name = "varde-" + UUID.randomUUID();
            IOException failure;
            try {
                EmbeddedPostgres started = EmbeddedPostgres.builder().setServerConfig("fsync", "off")
                    .setServerConfig("synchronous_commit", "off").setServerConfig("max_connections", "300")
                    .setServerConfig("max_prepared_transactions", "5").setServerConfig("cluster_name", name)
                    .setConnectConfig("socketTimeout", "5").start();
                if (isNamed(started, name)) {
                    return started;
                }
                failure = new IOException("Another server listens on port " + started.getPort());
                started.close();
            } catch (IOException e) {
                failure = e;
            }
            if (attempt == 3) {
                throw failure;
            }
        }
    }

    private static boolean isNamed(EmbeddedPostgres server, String name) {
        try (Connection conn = server.getPostgresDatabase().getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SHOW cluster_name")) {
            return rs.next() && name.equals(rs.getString(1));
        } catch (SQLException e) {
            return false; // it may have stopped since
        }
    }

    private static HikariDataSource createFrom(String template, String name, int poolSize) throws SQLException, IOException {
        if (server == null) {
            server = startServer();
        }
        try (Connection conn = server.getPostgresDatabase().getConnection(); Statement st = conn.createStatement()) {
            // The pool that migrated the template is closed, but its sessions may take a moment to end
            for (int attempt = 1; ; attempt++) {
                try {
                    st.execute("CREATE DATABASE " + name + " TEMPLATE " + template + " STRATEGY FILE_COPY");
                    break;
                } catch (SQLException e) {
                    if (!"55006".equals(e.getSQLState()) || attempt == 50) {
                        throw e;
                    }
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
                }
            }
        }
        HikariConfig config = new HikariConfig();
        long jitterMs = Math.max(0L, Long.getLong("varde.test.jdbcJitterMs", 0L));
        if (jitterMs > 0) {
            PGSimpleDataSource pg = new PGSimpleDataSource();
            pg.setServerNames(new String[] {"localhost"});
            pg.setPortNumbers(new int[] {server.getPort()});
            pg.setDatabaseName(name);
            pg.setUser("postgres");
            pg.setPassword("");
            config.setDataSource(jitterDataSource(pg, jitterMs, Long.getLong("varde.test.jdbcJitterSeed", 0x56A2DE_42L)));
        }
        config.setJdbcUrl("jdbc:postgresql://localhost:" + server.getPort() + "/" + name); // also for tests that ask for it
        config.setUsername("postgres");
        config.setPassword("");
        config.setMaximumPoolSize(poolSize);
        config.setMinimumIdle(Math.min(2, poolSize));
        return new HikariDataSource(config);
    }

    private static DataSource jitterDataSource(DataSource target, long maxJitterMs, long seed) {
        long maxNanos = TimeUnit.MILLISECONDS.toNanos(maxJitterMs);
        AtomicLong state = new AtomicLong(seed != 0 ? seed : 0x9E3779B97F4A7C15L);
        return (DataSource) Proxy.newProxyInstance(
            TestDb.class.getClassLoader(),
            new Class<?>[] {DataSource.class},
            (_, method, args) -> {
                if ("unwrap".equals(method.getName()) && args != null && args.length == 1
                        && args[0] instanceof Class<?> iface && iface.isInstance(target)) {
                    return target;
                }
                if ("isWrapperFor".equals(method.getName()) && args != null && args.length == 1
                        && args[0] instanceof Class<?> iface && iface.isInstance(target)) {
                    return true;
                }
                Object res = invokeUnwrapped(method, target, args);
                if ("getConnection".equals(method.getName()) && res instanceof Connection conn) {
                    return jitterConnection(conn, maxNanos, state);
                }
                return res;
            });
    }

    private static Connection jitterConnection(Connection target, long maxNanos, AtomicLong state) {
        return (Connection) Proxy.newProxyInstance(
            TestDb.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (_, method, args) -> {
                String name = method.getName();
                if ("unwrap".equals(name) || "isWrapperFor".equals(name)) {
                    return invokeUnwrapped(method, target, args);
                }
                if ("commit".equals(name)) {
                    parkJitter(maxNanos, state);
                }
                Object res = invokeUnwrapped(method, target, args);
                if (res instanceof CallableStatement cs) {
                    return jitterStatement(cs, CallableStatement.class, maxNanos, state);
                }
                if (res instanceof PreparedStatement ps) {
                    return jitterStatement(ps, PreparedStatement.class, maxNanos, state);
                }
                if (res instanceof Statement st) {
                    return jitterStatement(st, Statement.class, maxNanos, state);
                }
                return res;
            });
    }

    private static <S extends Statement> S jitterStatement(S target, Class<S> type, long maxNanos, AtomicLong state) {
        return type.cast(Proxy.newProxyInstance(
            TestDb.class.getClassLoader(),
            new Class<?>[] {type},
            (_, method, args) -> {
                if (method.getName().startsWith("execute")) {
                    parkJitter(maxNanos, state);
                }
                return invokeUnwrapped(method, target, args);
            }));
    }

    private static void parkJitter(long maxNanos, AtomicLong state) {
        if (Thread.currentThread().isInterrupted()) {
            return;
        }
        long next = state.updateAndGet(x -> {
            long z = x + 0x9E3779B97F4A7C15L;
            z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
            z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
            return z ^ (z >>> 31);
        });
        long delay = Long.remainderUnsigned(next, maxNanos + 1);
        if (delay > 0) {
            LockSupport.parkNanos(delay);
        }
    }

    private static Object invokeUnwrapped(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** Pushes one task per key from a node that runs nothing, so that a node started later finds them all. */
    static List<Long> seed(DataSource ds, String topic, TopicOptions options, String... keys) {
        try (Varde producer = Varde.builder(ds).nodeName("seed").migrateSchema(false).listenNotifications(false)
                .producerOnly().internalTopic(InternalTopic.producerOnly(topic, STRING, options)).build()) {
            producer.start();
            return producer.pushAll(Arrays.stream(keys).map(key -> TaskDraft.ofInternal(topic, STRING, key, "v")).toList())
                .stream().map(PushResult::taskId).toList();
        }
    }

    /** The first column of the first row. */
    static long query(DataSource ds, String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).as("a row from %s", sql).isTrue();
            return rs.getLong(1);
        }
    }

    static String show(Connection conn, String setting) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SHOW " + setting)) {
            assertThat(rs.next()).isTrue();
            return rs.getString(1);
        }
    }

    static int update(DataSource ds, String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            return st.executeUpdate(sql);
        }
    }

    /** Waits until a statement in this database waits for a lock. */
    static void awaitLockWait(DataSource ds) throws InterruptedException {
        awaitQuery(ds, "SELECT sign(count(*)) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND datname = current_database()", 1);
    }

    static void awaitQuery(DataSource ds, String sql, long result) throws InterruptedException {
        await(() -> {
            try {
                return query(ds, sql) == result;
            } catch (SQLException e) {
                throw new AssertionError(e);
            }
        });
    }

    public static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(5);
        }
    }
}
