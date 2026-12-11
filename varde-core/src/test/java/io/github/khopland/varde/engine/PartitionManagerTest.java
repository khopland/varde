package io.github.khopland.varde.engine;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.PostgresProtocol.ExpiredPartition;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the daily partition window ({@code -1 .. +PARTITION_DAYS_AHEAD} UTC days), the 1-RTT steady-state
 * {@code ensurePartitions} check, creation of missing partitions, and that retention drops are not undone.
 */
class PartitionManagerTest {

    private static final DateTimeFormatter SUFFIX = DateTimeFormatter.ofPattern("yyyyMMdd");
    private static final AtomicInteger DB_SEQ = new AtomicInteger();

    private static EmbeddedPostgres pg;
    private HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (pg != null) {
            pg.close();
        }
    }

    @BeforeEach
    void freshDatabase() throws SQLException {
        String db = "partitions_" + DB_SEQ.incrementAndGet();
        try (Connection admin = pg.getPostgresDatabase().getConnection(); Statement st = admin.createStatement()) {
            st.execute("CREATE DATABASE " + db);
        }
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/" + db);
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(4);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterEach
    void closePool() {
        if (ds != null) {
            ds.close();
        }
    }

    @Test
    void freshSchemaBootstrapsExactlyTheDefaultWindowAndSteadyStateIsOneCatalogQuery() throws SQLException {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            LocalDate today = dbToday(raw);
            List<String> expectedDays = days(today.minusDays(PostgresProtocol.PARTITION_DAYS_BACK),
                today.plusDays(PostgresProtocol.PARTITION_DAYS_AHEAD));
            assertThat(partitionDays(raw, "task_body")).containsExactlyElementsOf(expectedDays);
            assertThat(partitionDays(raw, "task_outcome")).containsExactlyElementsOf(expectedDays);

            raw.setAutoCommit(false);
            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts);
            assertThat(protocol.ensurePartitions(counting)).isZero();
            assertThat(rtts.get()).isEqualTo(1);
            // The read-only fast path takes no advisory lock and sets no lock_timeout
            assertThat(advisoryLocksHeld(raw)).isZero();
            assertThat(setting(raw, "lock_timeout")).isEqualTo("0");
            raw.commit();

            assertThat(protocol.findMissingUpcomingPartitions(raw, 2)).isEmpty();
        }
    }

    @Test
    void missingPartitionsAreCreatedWithDailyUtcBoundsThenSteadyStateIsOneQuery() throws SQLException {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection raw = ds.getConnection()) {
            raw.setAutoCommit(false);
            Instant center = protocol.dbNow(raw).plus(10, ChronoUnit.DAYS);
            LocalDate centerDay = center.atZone(ZoneOffset.UTC).toLocalDate();

            AtomicInteger rtts = new AtomicInteger();
            Connection counting = countingConnection(raw, rtts);
            // center-1 .. center+3 = 5 days x 2 tables, none of which exist yet
            assertThat(protocol.ensurePartitions(counting, center, 1, 3)).isEqualTo(10);
            // check + lock + re-check + one multi-statement DDL batch
            assertThat(rtts.get()).isEqualTo(4);
            raw.commit();

            for (LocalDate day = centerDay.minusDays(1); !day.isAfter(centerDay.plusDays(3)); day = day.plusDays(1)) {
                String expectedBound = "FOR VALUES FROM ('" + day + " 00:00:00+00') TO ('" + day.plusDays(1) + " 00:00:00+00')";
                assertThat(partitionBound(raw, "task_body_" + SUFFIX.format(day))).isEqualTo(expectedBound);
                assertThat(partitionBound(raw, "task_outcome_" + SUFFIX.format(day))).isEqualTo(expectedBound);
            }

            rtts.set(0);
            assertThat(protocol.ensurePartitions(counting, center, 1, 3)).isZero();
            assertThat(rtts.get()).isEqualTo(1);
            raw.commit();
        }
    }

    @Test
    void clockOffsetShiftsTheWindowAndHealthReportsMissingUpcomingPartitions() throws SQLException {
        try (Connection raw = ds.getConnection()) {
            LocalDate today = dbToday(raw);
            String plusTwo = SUFFIX.format(today.plusDays(2));
            try (Statement st = raw.createStatement()) {
                st.execute("DROP TABLE varde.task_outcome_" + plusTwo);
            }
            PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
            assertThat(protocol.findMissingUpcomingPartitions(raw, 2)).containsExactly("task_outcome_" + plusTwo);
            assertThat(protocol.ensurePartitions(raw)).isEqualTo(1);
            assertThat(protocol.findMissingUpcomingPartitions(raw, 2)).isEmpty();

            // A test clock 20 days ahead: the default window is centred on the shifted "today"
            PostgresProtocol shifted = PostgresProtocol.create(() -> Duration.ofDays(20));
            LocalDate shiftedToday = today.plusDays(20);
            assertThat(shifted.findMissingUpcomingPartitions(raw, 2)).hasSize(6);
            assertThat(shifted.ensurePartitions(raw)).isEqualTo(10);
            assertThat(partitionDays(raw, "task_body"))
                .containsAll(days(shiftedToday.minusDays(1), shiftedToday.plusDays(3)));
            assertThat(shifted.findMissingUpcomingPartitions(raw, 2)).isEmpty();
        }
    }

    @Test
    void droppedExpiredPartitionsStayDroppedAndLiveBodiesAreKept() throws SQLException {
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            Instant now = protocol.dbNow(conn);
            protocol.ensurePartitions(conn, now, 12, 0);
            short topic = protocol.ensureTopic(conn, "retain-2d",
                TopicOptions.builder().ordering(Ordering.FIFO).succeededRetentionDays(2).build());
            try (Statement st = conn.createStatement()) {
                // Created 10 days ago, finished an hour ago: still inside retention, so its body must stay replayable
                st.execute("""
                    WITH body AS (
                        INSERT INTO varde.task_body (id, created_at, topic_id, identifier, content_type, payload)
                        VALUES (424242, now() - interval '10 days', %d, 'keep', 'text', '\\x61'::bytea)
                        RETURNING id, created_at
                    )
                    INSERT INTO varde.task_outcome (task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures)
                    SELECT id, created_at, now() - interval '1 hour', %d, 'keep', 1, 1, 0 FROM body
                    """.formatted(topic, topic));
            }
            LocalDate today = dbToday(conn);
            String keptBody = "task_body_" + SUFFIX.format(today.minusDays(10));

            List<ExpiredPartition> expired = protocol.findExpiredPartitions(conn, 1);
            assertThat(expired).extracting(ExpiredPartition::partitionRel)
                .contains("task_body_" + SUFFIX.format(today.minusDays(11)),
                    "task_outcome_" + SUFFIX.format(today.minusDays(10)))
                .doesNotContain(keptBody);
            conn.setAutoCommit(true);
            for (ExpiredPartition part : expired) {
                assertThat(protocol.detachAndDropPartitionConcurrently(conn, part)).isTrue();
            }

            // The default window never resurrects dropped history and is back to a single catalog query
            AtomicInteger rtts = new AtomicInteger();
            assertThat(protocol.ensurePartitions(countingConnection(conn, rtts))).isZero();
            assertThat(rtts.get()).isEqualTo(1);
            assertThat(partitionDays(conn, "task_body")).contains(SUFFIX.format(today.minusDays(10)));
            assertThat(partitionDays(conn, "task_body")).doesNotContain(SUFFIX.format(today.minusDays(11)));
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("""
                     SELECT count(*) FROM varde.task_outcome o
                     JOIN varde.task_body b ON b.created_at = o.created_at AND b.id = o.task_id
                     WHERE o.task_id = 424242
                     """)) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        }
    }

    private static List<String> days(LocalDate from, LocalDate toInclusive) {
        List<String> out = new ArrayList<>();
        for (LocalDate d = from; !d.isAfter(toInclusive); d = d.plusDays(1)) {
            out.add(SUFFIX.format(d));
        }
        return out;
    }

    private static LocalDate dbToday(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT (now() AT TIME ZONE 'UTC')::date")) {
            rs.next();
            return rs.getObject(1, LocalDate.class);
        }
    }

    private static List<String> partitionDays(Connection conn, String parent) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
            SELECT substring(c.relname FROM '[0-9]{8}$')
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = p.relnamespace
            WHERE n.nspname = 'varde' AND p.relname = ?
            ORDER BY 1
            """)) {
            ps.setString(1, parent);
            try (ResultSet rs = ps.executeQuery()) {
                List<String> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(rs.getString(1));
                }
                return out;
            }
        }
    }

    private static String partitionBound(Connection conn, String partition) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("SET TIME ZONE 'UTC'");
            try (ResultSet rs = st.executeQuery(
                "SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE oid = 'varde." + partition + "'::regclass")) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static int advisoryLocksHeld(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static String setting(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT current_setting(?)")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    /** Counts statement executions (round trips) on statements created through the returned connection. */
    private static Connection countingConnection(Connection delegate, AtomicInteger counter) {
        Set<String> execMethods = Set.of("execute", "executeQuery", "executeUpdate", "executeLargeUpdate", "executeBatch");
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (proxy, method, args) -> {
                Object res = invoke(method, delegate, args);
                Class<?> iface = res instanceof PreparedStatement ? PreparedStatement.class
                    : res instanceof Statement ? Statement.class
                    : null;
                if (iface == null) {
                    return res;
                }
                return Proxy.newProxyInstance(
                    iface.getClassLoader(),
                    new Class<?>[] { iface },
                    (stProxy, stMethod, stArgs) -> {
                        if (execMethods.contains(stMethod.getName())) {
                            counter.incrementAndGet();
                        }
                        return invoke(stMethod, res, stArgs);
                    }
                );
            }
        );
    }

    private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
