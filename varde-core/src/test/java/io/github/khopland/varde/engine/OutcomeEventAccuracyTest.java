package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * An outcome event says what Postgres recorded, not what the handler decided: a decision on a task with a pending
 * cancel request is reported as {@link TaskEvent.Cancelled}, and one on a task this node no longer owns as
 * {@link TaskEvent.LostClaim}, while the other tasks of the batch keep their own outcome.
 */
class OutcomeEventAccuracyTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    /** Every decision that keeps or finishes a task without completing it. */
    enum Verdict {
        RETRY(() -> Decision.retry(new IllegalStateException("boom")), TaskEvent.Retried.class),
        LATER(() -> Decision.later(Duration.ofHours(1)), TaskEvent.Later.class),
        SUSPEND(() -> Decision.suspend("waiting"), TaskEvent.Suspended.class),
        DEAD_LETTER(() -> Decision.deadLetter(new IllegalStateException("bad")), TaskEvent.DeadLettered.class),
        FILTERED(() -> Decision.filtered("not ours"), TaskEvent.Filtered.class),
        CANCELLED(Decision::cancelled, TaskEvent.Cancelled.class);

        final Supplier<Decision> decision;
        final Class<? extends TaskEvent.Outcome> event;

        Verdict(Supplier<Decision> decision, Class<? extends TaskEvent.Outcome> event) {
            this.decision = decision;
            this.event = event;
        }
    }

    @ParameterizedTest
    @EnumSource(value = Verdict.class, names = { "RETRY", "LATER", "SUSPEND" })
    void pendingCancelRequestIsReportedAsCancelled(Verdict verdict) throws Exception {
        List<TaskEvent.Outcome> events = runBatch("cancel-" + slug(verdict), verdict,
            "UPDATE varde.run_queue SET cancel_requested_at = now() WHERE task_id = ");

        assertThat(of(events, "victim")).singleElement().isInstanceOf(TaskEvent.Cancelled.class);
        assertThat(of(events, "healthy-1")).singleElement().isInstanceOf(verdict.event);
        assertThat(of(events, "healthy-2")).singleElement().isInstanceOf(verdict.event);
        long victim = of(events, "victim").getFirst().run().taskId();
        assertThat(query("SELECT count(*) FROM varde.run_queue WHERE task_id = " + victim)).isZero();
        assertThat(query("SELECT outcome FROM varde.task_outcome WHERE task_id = " + victim)).isEqualTo(2);
    }

    @ParameterizedTest
    @EnumSource(Verdict.class)
    void decisionOnATaskTakenFromThisNodeIsReportedAsLostClaim(Verdict verdict) throws Exception {
        List<TaskEvent.Outcome> events = runBatch("fenced-" + slug(verdict), verdict,
            "DELETE FROM varde.run_queue WHERE task_id = ");

        assertThat(of(events, "victim")).singleElement().isInstanceOfSatisfying(TaskEvent.LostClaim.class,
            lost -> assertThat(lost.intended().getClass()).isEqualTo(verdict.decision.get().getClass()));
        assertThat(of(events, "healthy-1")).singleElement().isInstanceOf(verdict.event);
        assertThat(of(events, "healthy-2")).singleElement().isInstanceOf(verdict.event);
    }

    /** Runs a batch of three tasks that all decide {@code verdict}; {@code sabotage} hits one while it runs. */
    private static List<TaskEvent.Outcome> runBatch(String topic, Verdict verdict, String sabotage) throws Exception {
        TopicOptions options = TopicOptions.builder().ordering(Ordering.FIFO).concurrency(3).batchSize(3)
            .pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().withBackoff(Duration.ofHours(1), Duration.ofHours(1)))
            .build();
        PostgresProtocol protocol = PostgresProtocol.create(() -> Duration.ZERO);
        try (Connection conn = ds.getConnection()) {
            short id = protocol.ensureTopic(conn, topic, options);
            List<EncodedPush> items = new ArrayList<>();
            for (String key : List.of("healthy-1", "victim", "healthy-2")) {
                items.add(new EncodedPush(key, "text", "v".getBytes(StandardCharsets.UTF_8), "{}", "{}",
                    Insertion.APPEND, (short) 0, null, null, null, null, null, null, null));
            }
            protocol.pushBatch(conn, id, items);
        }

        List<TaskEvent.Outcome> outcomes = new CopyOnWriteArrayList<>();
        ConcurrentHashMap<String, Boolean> seen = new ConcurrentHashMap<>();
        try (Varde varde = Varde.builder(ds).nodeName(topic).migrateSchema(false).listenNotifications(false)
            .observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    if (event instanceof TaskEvent.Outcome outcome) {
                        outcomes.add(outcome);
                    }
                }
            })
            .internalTopic(InternalTopic.of(topic, String.class, options, task -> {
                assertThat(seen.putIfAbsent(task.identifier(), true)).as("runs once").isNull();
                if (task.identifier().equals("victim")) {
                    try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
                        assertThat(st.executeUpdate(sabotage + task.id())).isEqualTo(1);
                    }
                }
                return verdict.decision.get();
            }))
            .build()) {
            varde.start();
            await(() -> outcomes.size() >= 3);
            Thread.sleep(100);
        }
        assertThat(outcomes).as("one outcome per task").hasSize(3);
        return outcomes;
    }

    private static List<TaskEvent.Outcome> of(List<TaskEvent.Outcome> events, String identifier) {
        return events.stream().filter(e -> e.run().identifier().equals(identifier)).toList();
    }

    private static String slug(Verdict verdict) {
        return verdict.name().toLowerCase(java.util.Locale.ROOT).replace('_', '-');
    }

    private static long query(String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertThat(rs.next()).isTrue();
            return rs.getLong(1);
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("condition was not met in time").isLessThan(deadline);
            Thread.sleep(5);
        }
    }
}
