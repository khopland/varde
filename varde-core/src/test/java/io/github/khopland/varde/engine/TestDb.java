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
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/** One Postgres server for all test classes in this JVM, with a database for each. */
public final class TestDb {

    static final TypeRef<String> STRING = TypeRef.of(String.class);
    private static final AtomicInteger DATABASES = new AtomicInteger();
    private static EmbeddedPostgres server;

    private TestDb() {}

    /** A pool on a new database that has Varde's schema. */
    public static HikariDataSource create(int poolSize) throws SQLException, IOException {
        HikariDataSource ds = createEmpty(poolSize);
        SchemaMigrator.migrate(ds);
        return ds;
    }

    public static synchronized HikariDataSource createEmpty(int poolSize) throws SQLException, IOException {
        if (server == null) {
            server = EmbeddedPostgres.builder().setServerConfig("fsync", "off").setServerConfig("synchronous_commit", "off")
                .setServerConfig("max_connections", "300").setServerConfig("max_prepared_transactions", "5").start();
        }
        String name = "test" + DATABASES.incrementAndGet();
        try (Connection conn = server.getPostgresDatabase().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE " + name);
        }
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:" + server.getPort() + "/" + name);
        config.setUsername("postgres");
        config.setPassword("");
        config.setMaximumPoolSize(poolSize);
        return new HikariDataSource(config);
    }

    /** Pushes one task per key from a node that runs nothing, so that a node started later finds them all. */
    static List<Long> seed(DataSource ds, String topic, TopicOptions options, String... keys) {
        try (Varde producer = Varde.builder(ds).nodeName("seed").migrateSchema(false).listenNotifications(false)
                .processingEnabled(false).internalTopic(InternalTopic.producerOnly(topic, STRING, options)).build()) {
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

    static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(5);
        }
    }
}
