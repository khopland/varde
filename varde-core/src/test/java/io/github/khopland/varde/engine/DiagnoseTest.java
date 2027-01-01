package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Diagnosis.Finding;
import io.github.khopland.varde.Diagnosis.Problem;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyDual;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** {@code VardeAdmin.diagnose}: a finding for everything that can be wrong, and none when all is well. */
class DiagnoseTest {

    private static final TopicOptions DEFAULTS = TopicOptions.defaults();
    /** Takes a transaction for forgotten after a while that no other in these tests lasts, or when 20 others have begun. */
    /** At least the second that {@link #IMPATIENT} allows, and more on a busy machine. */
    private static final String OPEN_FOR_A_WHILE = "has had a transaction open for [1-9]\\d*(\\.\\d)? s";
    private static final EngineDiagnosis.Limits IMPATIENT = new EngineDiagnosis.Limits(Duration.ofSeconds(10), Duration.ofSeconds(1), 20);

    private static final AtomicInteger ROLES = new AtomicInteger();

    private HikariDataSource ds;
    private final CountDownLatch release = new CountDownLatch(1);

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(12);
    }

    @AfterEach
    void closePool() {
        release.countDown();
        ds.close();
    }

    private Varde.Builder builder() {
        return Varde.builder(ds).nodeName("here").migrateSchema(false).listenNotifications(false);
    }

    /** Has a handler for each topic that does as the task's identifier says. */
    private VardeEngine started(TopicOptions options, String... topics) {
        return started(builder(), options, topics);
    }

    private VardeEngine started(Varde.Builder builder, TopicOptions options, String... topics) {
        for (String topic : topics) {
            builder.internalTopic(InternalTopic.of(topic, TestDb.STRING, options, task -> switch (task.identifier()) {
                case "wait" -> {
                    release.await();
                    yield Decision.success();
                }
                case "die" -> Decision.deadLetter(new IllegalStateException("broken for good"));
                case "aside" -> Decision.suspend("ask Kari");
                case "fail" -> Decision.retry(new IllegalStateException("no luck"));
                default -> task.identifier().startsWith("fail") ? Decision.retry(new IllegalStateException("no luck")) : Decision.success();
            }));
        }
        VardeEngine varde = (VardeEngine) builder.build();
        varde.start();
        return varde;
    }

    /** As if the tasks had been pushed a while ago. */
    private void age(String interval) throws SQLException {
        TestDb.update(ds, "UPDATE varde.run_queue SET run_at = run_at - interval '" + interval + "' WHERE stage = 0");
    }

    /** Waits until a pool, which fills up in the background, opens no more connections. */
    private static void awaitFull(HikariDataSource pool) throws InterruptedException {
        TestDb.await(() -> pool.getHikariPoolMXBean().getTotalConnections() >= pool.getMinimumIdle());
    }

    private static List<Finding> diagnose(VardeEngine varde) {
        return varde.admin().diagnose().findings();
    }

    /** What is found by {@link #IMPATIENT} once there is anything. */
    private static List<Finding> soon(VardeEngine varde) throws InterruptedException {
        AtomicReference<List<Finding>> found = new AtomicReference<>(List.of());
        TestDb.await(() -> {
            found.set(new EngineDiagnosis(varde, IMPATIENT).diagnose().findings());
            return !found.get().isEmpty();
        });
        return found.get();
    }

    private static Finding only(VardeEngine varde) {
        return only(diagnose(varde));
    }

    private static Finding only(List<Finding> findings) {
        assertThat(findings).hasSize(1);
        assertThat(findings.getFirst().advice()).isNotBlank();
        return findings.getFirst();
    }

    /** Pushes from another node, since what a node pushes itself it runs at once. */
    private long seed(String topic, TopicOptions options, String... keys) {
        return TestDb.seed(ds, topic, options, keys).getLast();
    }

    // ---- topics ----

    @Test
    void findsNothingWhenAllIsWell() throws Exception {
        try (VardeEngine varde = started(DEFAULTS, "mail")) {
            seed("mail", DEFAULTS, "a", "b");
            TestDb.await(() -> varde.admin().topic("mail").stats().ready() == 0);
            Diagnosis diagnosis = varde.admin().diagnose();
            assertThat(diagnosis.findings()).isEmpty();
            assertThat(diagnosis.node()).isEqualTo("here");

            varde.admin().topic("mail").pause("the ERP is down", "kari");
            seed("mail", DEFAULTS, "c");
            assertThat(diagnose(varde)).as("it has not waited for a minute").isEmpty();
        }
    }

    @Test
    void namesATopicThatIsPausedWhileTasksWait() throws Exception {
        try (VardeEngine varde = started(DEFAULTS, "mail")) {
            varde.admin().topic("mail").pause("the ERP is down", "kari");
            long task = seed("mail", DEFAULTS, "a");
            age("5 minutes");
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.TOPIC_PAUSED);
            assertThat(finding.topic()).isEqualTo("mail");
            assertThat(finding.since()).as("when it was paused").isNotNull();
            assertThat(finding.message()).isEqualTo(
                "1 task waits on \"mail\", for 5 min (task " + task + "). The topic is paused by kari: the ERP is down");
        }
    }

    @Test
    void tellsATopicWithoutAHandlerFromAClusterWithoutNodes() throws Exception {
        seed("old-name", DEFAULTS, "a", "b");
        seed("other", DEFAULTS, "a");
        age("2 minutes");
        try (VardeEngine off = (VardeEngine) builder().producerOnly().build()) {
            off.start();
            assertThat(only(off).problem()).as("one finding for all topics").isEqualTo(Problem.NO_NODE);
            assertThat(only(off).message()).startsWith("No node that runs tasks is running, and this one is producer-only. ").endsWith(". So do those of 1 other topic");
            seed("third", DEFAULTS, "a");
            age("2 minutes");
            assertThat(only(off).message()).endsWith(". So do those of 2 other topics");

            try (VardeEngine _ = started(DEFAULTS, "new-name")) {
                assertThat(diagnose(off)).extracting(Finding::problem, Finding::topic)
                    .containsExactlyInAnyOrder(tuple(Problem.NO_HANDLER, "old-name"), tuple(Problem.NO_HANDLER, "other"),
                        tuple(Problem.NO_HANDLER, "third"));
                assertThat(diagnose(off).getFirst().advice()).contains("TopicRef.of(\"");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"die", "aside", "fail"})
    void namesTheTaskThatBlocksAKey(String first) throws Exception {
        TopicOptions options = TopicOptions.builder().ordering(Ordering.SINGULAR)
            .laneBlocking(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED).retryPolicy(RetryPolicy.exponential(Duration.ofHours(1), Duration.ofHours(1)).attempts(5)).build();
        try (VardeEngine varde = started(options, "stock")) {
            long blocking = seed("stock", options, first);
            TestDb.await(() -> {
                var stats = varde.admin().topic("stock").stats();
                return stats.active() + stats.ready() == 0;
            });
            seed("stock", options, first);
            age("10 minutes");
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.KEY_BLOCKED);
            assertThat(finding.taskId()).as("the one to do something about").isEqualTo(blocking);
            assertThat(finding.message()).startsWith("1 task waits on \"stock\", for 10 min (task ").contains("Task " + blocking + " of the same key ");
            assertThat(finding.advice()).contains("task " + blocking);
        }
    }

    @Test
    void namesAGateThatHoldsBackATopic() throws Exception {
        Varde.Builder gated = builder().extension(new TopicExtension() {
            @Override
            public String name() {
                return "gate";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return _ -> ClaimGate.ClaimPermit.defer(Duration.ofHours(1));
            }
        });
        try (VardeEngine varde = started(gated, DEFAULTS, "mail")) {
            seed("mail", DEFAULTS, "a");
            age("2 minutes");
            TestDb.await(() -> varde.testHooks().claimGateDeferDelay("mail").isPresent());
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.GATE);
            assertThat(finding.message()).contains("such as a rate limit");
            long urgent = seed("mail", DEFAULTS, "b");
            TestDb.update(ds, "UPDATE varde.run_queue SET priority = 1 WHERE task_id = " + urgent);
            assertThat(only(varde).problem()).as("that another task goes first matters less").isEqualTo(Problem.GATE);
        }
        TopicOptions keyed = TopicOptions.builder().ordering(Ordering.SINGULAR).build();
        try (VardeEngine varde = started(gated, keyed, "stock")) {
            seed("stock", keyed, "a");
            age("2 minutes");
            long urgent = seed("stock", keyed, "a");
            TestDb.update(ds, "UPDATE varde.run_queue SET priority = 1 WHERE task_id = " + urgent);
            TestDb.await(() -> varde.testHooks().claimGateDeferDelay("stock").isPresent());
            assertThat(diagnose(varde)).filteredOn(f -> "stock".equals(f.topic())).as("nor one of the same key")
                .extracting(Finding::problem).containsExactly(Problem.GATE);
        }
    }

    @Test
    void namesATopicThatFallsBehind() throws Exception {
        TopicOptions options = TopicOptions.builder().concurrency(1).build();
        try (VardeEngine varde = started(options, "mail"); VardeEngine elsewhere = started(DEFAULTS, "other")) {
            seed("mail", options, "wait");
            TestDb.await(() -> varde.admin().topic("mail").stats().active() == 1);
            long waiting = seed("mail", options, "a", "b");
            age("3 minutes");
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.BACKLOG);
            assertThat(finding.message()).startsWith("2 tasks wait on \"mail\", the longest for 3 min (task ").contains("while 1 runs", "concurrency");
            assertThat(finding.taskId()).isLessThan(waiting);
            assertThat(only(elsewhere).advice()).as("the other node knows better").contains("a node that handles \"mail\"");
            release.countDown();
        }
    }

    @Test
    void namesATopicWhoseTasksFail() throws Exception {
        TopicOptions options = TopicOptions.builder().retryPolicy(RetryPolicy.exponential(Duration.ofHours(1), Duration.ofHours(1)).attempts(5)).build();
        try (VardeEngine varde = started(options, "mail")) {
            String[] keys = new String[EngineDiagnosis.MANY_FAILED];
            for (int i = 1; i < keys.length; i++) {
                keys[i] = "fail" + i;
            }
            keys[0] = "ok";
            seed("mail", options, keys);
            TestDb.await(() -> varde.admin().topic("mail").stats().scheduled() == keys.length - 1);
            assertThat(diagnose(varde)).as("a few bad ones").isEmpty();

            seed("mail", options, "fail");
            TestDb.await(() -> varde.admin().topic("mail").stats().scheduled() == keys.length);
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.FAILING);
            assertThat(finding.topic()).isEqualTo("mail");
            assertThat(finding.taskId()).isNotNull();
            assertThat(finding.message()).startsWith("10 tasks of \"mail\" have failed and wait for another attempt. The first of them failed ")
                .as("what failed may be in the error, which not everyone may see").doesNotContain("no luck");
        }
    }

    @Test
    void namesTheLimitOfTheApplicationThatIsExceeded() throws Exception {
        TopicOptions options = TopicOptions.defaults();
        try (VardeEngine varde = started(builder().maxTotalQueueSize(2), options, "mail")) {
            varde.admin().topic("mail").pause();
            seed("mail", options, "a", "b");
            assertThat(diagnose(varde)).as("at the limit").isEmpty();
            seed("mail", options, "c");
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.HEALTH_LIMIT);
            assertThat(finding.topic()).isNull();
            assertThat(finding.message()).startsWith("All topics together: total queue size 3");
            assertThat(finding.advice()).startsWith("See whether tasks come in faster").endsWith("maxTotalQueueSize.");
        }
    }

    @Test
    void anInterruptEndsTheChecksAndIsKept() {
        try (VardeEngine varde = started(DEFAULTS, "mail")) {
            Thread.currentThread().interrupt();
            varde.admin().diagnose();
            assertThat(Thread.interrupted()).isTrue();
        }
    }

    @Test
    void namesOptionsThatDiffer() {
        try (VardeEngine old = started(TopicOptions.builder().settingsVersion(1).build(), "mail", "same");
             VardeEngine _ = started(TopicOptions.builder().settingsVersion(2).succeededRetentionDays(3).build(), "mail")) {
            Finding finding = only(old);
            assertThat(finding.problem()).isEqualTo(Problem.SETTINGS_DIFFER);
            assertThat(finding.topic()).isEqualTo("mail");
            assertThat(finding.message()).contains("succeeded_retention_days (local=0, db=3)");
        }
    }

    // ---- Postgres ----

    /** A session of its own on the database, or on another one of the same server. */
    private Connection session(String user, String database) throws SQLException {
        URI url = URI.create(ds.getJdbcUrl().substring("jdbc:".length()));
        Properties properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("ApplicationName", "report");
        properties.setProperty("preferQueryMode", "simple"); // as psql does
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + url.getPort() + "/" + (database != null ? database
            : url.getPath().substring(1)), properties);
    }

    private static int pid(Connection conn) throws SQLException {
        return conn.unwrap(PGConnection.class).getBackendPID();
    }

    private static void execute(Connection conn, String... statements) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wrote", "wrote in another database", "has a snapshot"})
    void namesASessionThatKeepsPostgresFromCleaningUp(String what) throws Exception {
        try (Connection forgotten = session("postgres", what.endsWith("another database") ? "postgres" : null)) {
            forgotten.setAutoCommit(false);
            execute(forgotten, what.startsWith("wrote") ? "SELECT pg_current_xact_id()"
                : "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT 1");
            try (VardeEngine varde = started(DEFAULTS, "mail")) {
                Finding finding = only(soon(varde));
                assertThat(finding.problem()).isEqualTo(Problem.CLEANUP_BLOCKED);
                assertThat(finding.message()).startsWith("Session " + pid(forgotten) + " (user postgres, report) has had a transaction open for ")
                    .containsPattern(OPEN_FOR_A_WHILE)
                    .contains(", and is idle in transaction now. ");
                assertThat(diagnose(varde)).as("not for five minutes yet").isEmpty();
                assertThat(finding.advice()).contains("pg_terminate_backend(" + pid(forgotten) + ")", "idle_in_transaction_session_timeout");
                assertThat(finding.since()).isNotNull();
                assertThat(fixes(finding)).contains("terminate the blocking backend (pid " + pid(forgotten) + ")");

                forgotten.rollback();
                assertThat(new EngineDiagnosis(varde, IMPATIENT).diagnose().findings()).isEmpty();
            }
        }
    }

    @Test
    void leavesASessionAloneThatHoldsNothingBack() throws Exception {
        try (Connection elsewhere = session("postgres", "postgres"); Connection reader = session("postgres", null);
             Connection forgotten = session("postgres", null); VardeEngine varde = started(DEFAULTS, "mail")) {
            elsewhere.setAutoCommit(false);
            execute(elsewhere, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT 1");
            // Has a snapshot for each statement only
            execute(reader, "BEGIN; SELECT 1");
            forgotten.setAutoCommit(false);
            execute(forgotten, "SELECT pg_current_xact_id()");
            assertThat(only(soon(varde)).message()).as("the last to begin").startsWith("Session " + pid(forgotten) + " ");
        }
    }

    @Test
    void namesAPreparedTransactionThatNobodyFinished() throws Exception {
        try (Connection conn = session("postgres", null); VardeEngine varde = started(DEFAULTS, "mail")) {
            execute(conn, "BEGIN; SELECT pg_current_xact_id(); PREPARE TRANSACTION 'it''s mine'");
            try {
                assertThat(diagnose(varde)).isEmpty();
                assertThat(only(soon(varde))).satisfies(finding -> {
                    assertThat(finding.problem()).isEqualTo(Problem.CLEANUP_BLOCKED);
                    assertThat(finding.message()).startsWith("The prepared transaction 'it's mine' of user postgres in the database ");
                    assertThat(finding.advice()).contains("ROLLBACK PREPARED 'it''s mine'");
                });
            } finally {
                execute(conn, "ROLLBACK PREPARED 'it''s mine'");
            }
        }
    }

    private static String fixes(Finding finding) {
        return Objects.requireNonNull(finding.diagnostic()).fixes().toString();
    }

    /** A standby whose oldest query still sees the rows of transactions from {@code xmin} on. */
    private CopyDual standby(Connection conn, String slot, long xmin) throws SQLException {
        CopyDual stream = conn.unwrap(PGConnection.class).getCopyAPI()
            .copyDual("START_REPLICATION " + (slot != null ? "SLOT " + slot + " " : "") + "PHYSICAL " + position());
        ByteBuffer feedback = ByteBuffer.allocate(25).put((byte) 'h').putLong(0).putInt((int) xmin).putInt((int) (xmin >> 32)).putInt(0).putInt(0);
        stream.writeToCopy(feedback.array(), 0, 25);
        stream.flushCopy();
        return stream;
    }

    private String position() throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); var rs = st.executeQuery("SELECT pg_current_wal_flush_lsn()")) {
            rs.next();
            return rs.getString(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void namesAStandbyThatStillNeedsOldRows(boolean slot) throws Exception {
        String url = ds.getJdbcUrl() + "?user=postgres&replication=true&preferQueryMode=simple&assumeMinServerVersion=15&ApplicationName=replica";
        long before = TestDb.query(ds, "SELECT pg_current_xact_id()::text::bigint");
        if (slot) {
            TestDb.query(ds, "SELECT count(*) FROM pg_create_physical_replication_slot('standby_1', true)");
        }
        try (VardeEngine varde = started(DEFAULTS, "mail")) {
            try (Connection conn = DriverManager.getConnection(url)) {
                standby(conn, slot ? "standby_1" : null, before);
                for (int i = 0; i < 20; i++) {
                    TestDb.query(ds, "SELECT pg_current_xact_id()::text::bigint");
                }
                Finding finding = only(soon(varde));
                assertThat(finding.problem()).isEqualTo(Problem.CLEANUP_BLOCKED);
                assertThat(finding.message()).startsWith(slot ? "A standby that uses the replication slot standby_1 has kept an old snapshot while "
                    : "The standby replica has kept an old snapshot while ");
                assertThat(finding.advice()).contains(slot ? "pg_drop_replication_slot('standby_1')" : "hot_standby_feedback");
                assertThat(fixes(finding)).as("ending its connection here doesn't help").doesNotContain("pg_terminate_backend");
                assertThat(diagnose(varde)).as("not many yet").isEmpty();
            }
        } finally {
            if (slot) {
                TestDb.await(() -> {
                    try {
                        return TestDb.query(ds, "SELECT count(*) FROM pg_replication_slots WHERE active") == 0;
                    } catch (SQLException e) {
                        throw new AssertionError(e);
                    }
                });
                TestDb.query(ds, "SELECT count(*) FROM pg_drop_replication_slot('standby_1')");
            }
        }
    }

    /** The same database for a user that may use Varde's tables, and see no other sessions. */
    /** Roles belong to the whole server, which other tests use as well. */
    private HikariDataSource unprivileged() throws SQLException {
        String role = "may_not_" + ROLES.incrementAndGet();
        TestDb.update(ds, "CREATE ROLE " + role + " LOGIN");
        TestDb.update(ds, "GRANT ALL ON SCHEMA varde TO " + role);
        TestDb.update(ds, "GRANT ALL ON ALL TABLES IN SCHEMA varde TO " + role);
        TestDb.update(ds, "GRANT ALL ON ALL SEQUENCES IN SCHEMA varde TO " + role);
        HikariDataSource own = new HikariDataSource();
        own.setJdbcUrl(ds.getJdbcUrl());
        own.setUsername(role);
        own.setMaximumPoolSize(4);
        return own;
    }

    @Test
    void saysSoWhenItMayNotSeeOtherSessions() throws Exception {
        try (HikariDataSource own = unprivileged(); Connection forgotten = session("postgres", null);
             VardeEngine varde = (VardeEngine) Varde.builder(own).nodeName("here").migrateSchema(false).listenNotifications(false).build()) {
            varde.start();
            awaitFull(ds); // a session that starts looks old as well to a user that may not see it
            awaitFull(own);
            forgotten.setAutoCommit(false);
            execute(forgotten, "SELECT pg_current_xact_id()");
            Finding hidden = only(varde);
            assertThat(hidden.problem()).isEqualTo(Problem.NOT_CHECKED);
            assertThat(hidden.message()).startsWith("The database user " + own.getUsername() + " may not see what ")
                .containsPattern("see what ([2-9]|\\d\\d+) sessions of other users do")
                .containsPattern("since which (1 transaction has begun|(0|[2-9]|\\d\\d+) transactions have begun)$")
                .contains("The oldest is that of session " + pid(forgotten) + " (user postgres, report), since which ");
            assertThat(hidden.advice()).contains("GRANT pg_read_all_stats TO " + own.getUsername());

            for (int i = 0; i < 20; i++) {
                TestDb.query(ds, "SELECT pg_current_xact_id()::text::bigint");
            }
            assertThat(new EngineDiagnosis(varde, IMPATIENT).diagnose().findings()).as("so many others began that it must be old")
                .extracting(Finding::problem).containsExactly(Problem.CLEANUP_BLOCKED, Problem.NOT_CHECKED);

            TestDb.update(ds, "GRANT pg_read_all_stats TO " + own.getUsername());
            assertThat(diagnose(varde)).as("it sees that this has not been open for long").isEmpty();
            assertThat(only(soon(varde)).message()).containsPattern(OPEN_FOR_A_WHILE);
        }
    }

    /** To Postgres, a snapshot is as old as the oldest transaction that was open when it was taken. */
    @Test
    void blamesTheSessionWhoseTransactionItIsAndNotThoseThatCameLater() throws Exception {
        try (HikariDataSource own = unprivileged(); Connection before = session("postgres", null);
             Connection forgotten = session("postgres", null); Connection after = session("postgres", null);
             VardeEngine varde = (VardeEngine) Varde.builder(own).migrateSchema(false).listenNotifications(false).build()) {
            varde.start();
            forgotten.setAutoCommit(false);
            execute(forgotten, "SELECT pg_current_xact_id()");
            for (Connection reader : List.of(before, after)) {
                reader.setAutoCommit(false);
                reader.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
                execute(reader, "SELECT 1");
            }
            assertThat(only(varde).message()).contains("The oldest is that of session " + pid(forgotten) + " (");
        }
    }

    /**
     * Autovacuum has a snapshot for a moment, which is as old as the oldest transaction. Its launcher has no database, as a
     * standby. Here it keeps its snapshot, and can look like one of its workers, which have one.
     */
    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void blamesNoProcessOfPostgresItself(boolean hidden, boolean worker) throws Exception {
        new FakeServer(ds);
        try (HikariDataSource own = unprivileged(); Connection forgotten = session("postgres", null);
             VardeEngine varde = (VardeEngine) Varde.builder(hidden ? own : ds).migrateSchema(false).listenNotifications(false).build()) {
            varde.start();
            forgotten.setAutoCommit(false);
            execute(forgotten, "SELECT pg_current_xact_id()");
            TestDb.update(ds, "DO $$ BEGIN EXECUTE format('CREATE VIEW fake.pg_stat_activity AS"
                + " SELECT COALESCE(a.datid, d.oid) AS datid, COALESCE(a.datname, d.datname) AS datname, pid, usename, application_name,"
                + " state, xact_start, backend_xid, backend_type, CASE WHEN l.pid IS NULL THEN backend_xmin ELSE l.xmin END AS backend_xmin"
                + " FROM pg_catalog.pg_stat_activity a LEFT JOIN (SELECT %s AS pid, %L::xid AS xmin) l USING (pid)"
                + " LEFT JOIN pg_database d ON " + worker + " AND l.pid IS NOT NULL AND d.datname = current_database()',"
                + " (SELECT pid FROM pg_catalog.pg_stat_activity WHERE backend_type = 'autovacuum launcher'),"
                + " (SELECT backend_xid FROM pg_catalog.pg_stat_activity WHERE pid = " + pid(forgotten) + ")); END $$");
            TestDb.update(ds, "GRANT USAGE ON SCHEMA fake TO PUBLIC");
            TestDb.update(ds, "GRANT SELECT ON ALL TABLES IN SCHEMA fake TO PUBLIC");
            for (int i = 0; i < 20; i++) {
                TestDb.query(ds, "SELECT pg_current_xact_id()::text::bigint");
            }
            assertThat(soon(varde)).filteredOn(finding -> finding.problem() == Problem.CLEANUP_BLOCKED).singleElement()
                .satisfies(finding -> assertThat(finding.message()).startsWith("Session " + pid(forgotten) + " "));
        }
    }

    @Test
    void namesWhatItCouldNotCheckAndStillTellsTheRest() throws Exception {
        TestDb.update(ds, "REVOKE SELECT ON pg_stat_progress_vacuum FROM PUBLIC");
        try (HikariDataSource own = unprivileged();
             VardeEngine varde = (VardeEngine) Varde.builder(own).migrateSchema(false).listenNotifications(false).build()) {
            varde.start();
            seed("gone", DEFAULTS, "a");
            age("2 minutes");
            assertThat(diagnose(varde)).extracting(Finding::problem).containsExactly(Problem.NO_HANDLER, Problem.NOT_CHECKED);
            assertThat(diagnose(varde).getLast().message())
                .startsWith("Varde could not check what keeps Postgres from cleaning up: ").contains("permission denied");
        }
    }

    // ---- this node ----

    @Test
    void namesAPoolThatIsTooSmall() throws Exception {
        ds.setMaximumPoolSize(3);
        try (VardeEngine varde = started(DEFAULTS, "mail")) {
            EngineDiagnosis.Limits hurried = new EngineDiagnosis.Limits(Duration.ofMillis(1_500), Duration.ofMinutes(5), 500_000);
            List<Connection> taken = Collections.synchronizedList(new ArrayList<>());
            for (int i = 0; i < 3; i++) {
                taken.add(ds.getConnection());
            }
            List<Finding> findings = new EngineDiagnosis(varde, hurried).diagnose().findings();
            for (Connection conn : taken) {
                conn.close();
            }
            assertThat(findings).extracting(Finding::problem).contains(Problem.POOL_TOO_SMALL, Problem.NOT_CHECKED).doesNotContain(Problem.DATABASE);
            Finding pool = findings.stream().filter(f -> f.problem() == Problem.POOL_TOO_SMALL).findFirst().orElseThrow();
            assertThat(pool.message()).matches("(1 database call|([2-9]|\\d\\d+) database calls) of this node had to wait .*");
            assertThat(pool.message()).contains("The pool has at most 3 connections, of which 3 are in use now while ");

            TestDb.await(varde::isHealthy);
            assertThat(diagnose(varde)).as("remembered for a while").extracting(Finding::problem).containsExactly(Problem.POOL_TOO_SMALL);
        }
    }

    @Test
    void saysWhyThereIsNoAnswer() {
        String none = "This node gets no answer from the database";
        assertThat(EngineDiagnosis.noAnswer(null, Duration.ofSeconds(5))).isEqualTo(none + " within 5 s");
        assertThat(EngineDiagnosis.noAnswer(new IllegalStateException("broken"), Duration.ofSeconds(5))).isEqualTo(none + ": broken");
        assertThat(EngineDiagnosis.noAnswer(new VardeException("Database call failed", new SQLException("starting up", "57P03")),
            Duration.ofSeconds(5))).as("the cause says more").isEqualTo(none + ": starting up");
    }

    @Test
    void namesADatabaseThatDoesNotAnswer() throws Exception {
        URI url = URI.create(ds.getJdbcUrl().substring("jdbc:".length()));
        try (SilentNetwork network = new SilentNetwork(url.getPort()); HikariDataSource through = new HikariDataSource()) {
            through.setJdbcUrl("jdbc:postgresql://localhost:" + network.port() + url.getPath());
            through.setUsername("postgres");
            through.setMaximumPoolSize(4);
            through.setConnectionTimeout(500);
            through.setValidationTimeout(250);
            try (VardeEngine varde = (VardeEngine) Varde.builder(through).migrateSchema(false).listenNotifications(false).build()) {
                varde.start();
                awaitFull(through); // or a connection opened in between would get an answer
                network.startingUp(1_000);
                network.drop();
                EngineDiagnosis.Limits hurried = new EngineDiagnosis.Limits(Duration.ofSeconds(5), Duration.ofMinutes(5), 500_000);
                Finding finding = new EngineDiagnosis(varde, hurried).diagnose().findings().getFirst();
                assertThat(finding.problem()).isEqualTo(Problem.DATABASE);
                assertThat(finding.message()).startsWith("This node gets no answer from the database");
                network.startingUp(0);
            }
        }
    }

    /** The calls that wait for its answer keep their connections, so the pool looks too small as well. */
    @Test
    void namesADatabaseThatDoesNotAnswerWhileThePoolIsUsedUp() throws Exception {
        URI url = URI.create(ds.getJdbcUrl().substring("jdbc:".length()));
        try (SilentNetwork network = new SilentNetwork(url.getPort()); HikariDataSource through = new HikariDataSource()) {
            through.setJdbcUrl("jdbc:postgresql://localhost:" + network.port() + url.getPath());
            through.setUsername("postgres");
            through.setMaximumPoolSize(2);
            try (VardeEngine varde = (VardeEngine) Varde.builder(through).migrateSchema(false).listenNotifications(false).build()) {
                varde.start();
                EngineDiagnosis.Limits hurried = new EngineDiagnosis.Limits(Duration.ofMillis(1_500), Duration.ofMinutes(5), 500_000);
                try (Connection _ = through.getConnection(); Connection _ = through.getConnection()) {
                    assertThat(new EngineDiagnosis(varde, hurried).diagnose().findings()).as("it answers others")
                        .extracting(Finding::problem).contains(Problem.POOL_TOO_SMALL).doesNotContain(Problem.DATABASE);
                    network.startingUp(1_000);
                    Finding finding = only(new EngineDiagnosis(varde, hurried).diagnose().findings());
                    assertThat(finding.problem()).isEqualTo(Problem.DATABASE);
                    assertThat(finding.message()).isEqualTo("This node gets no answer from the database: FATAL: the database system is starting up");
                    network.startingUp(0);
                }
            }
        }
    }

    @Test
    void asksOutsideThePoolWhetherPostgresAnswers() throws Exception {
        assertThat((Throwable) PoolInfo.silence(ds)).isNull();
        assertThat((Throwable) PoolInfo.silence(at(ds.getJdbcUrl() + "nowhere"))).as("no such database is an answer").isNull();
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            assertThat((Throwable) PoolInfo.silence(at("jdbc:postgresql://localhost:" + silent.getLocalPort() + "/any?loginTimeout=60"))).isNotNull();
        }
    }

    private static HikariDataSource at(String url) {
        HikariDataSource pool = new HikariDataSource(); // opens nothing until it is asked for a connection
        pool.setJdbcUrl(url);
        pool.setUsername("postgres");
        return pool;
    }

    @Test
    void namesANodeThatRunsNothing() throws Exception {
        VardeEngine varde = started(DEFAULTS, "mail");
        try (varde) {
            varde.lease.fenced = true;
            assertThat(only(varde).message()).startsWith("This node has lost its lease");
            varde.lease.fenced = false;
        }
        assertThat(only(varde).problem()).isEqualTo(Problem.NODE_DOWN);
        assertThat(only(varde).message()).isEqualTo("This node has stopped, so it runs no tasks");
        assertThat(only((VardeEngine) builder().build()).message()).isEqualTo("This node has not been started, so it runs no tasks");
        seed("mail", DEFAULTS, "a");
        age("2 minutes");
        assertThat(diagnose(varde)).as("what holds back the most comes first").extracting(Finding::problem)
            .containsExactly(Problem.NODE_DOWN, Problem.NO_NODE);
    }

    @Test
    void namesANodeThatHearsNothing() throws Exception {
        String url = ds.getJdbcUrl() + "?user=nobody";
        try (VardeEngine varde = started(builder().listenNotifications(true).listenUrl(url), DEFAULTS, "mail")) {
            TestDb.await(() -> varde.lifecycle.bus.isDeaf());
            Finding finding = only(varde);
            assertThat(finding.problem()).isEqualTo(Problem.NO_NOTIFICATIONS);
            assertThat(finding.message()).contains("finds those only when it polls", "listenUrl");
        }
    }
}
