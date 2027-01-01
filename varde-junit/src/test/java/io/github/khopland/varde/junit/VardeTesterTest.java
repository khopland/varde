package io.github.khopland.varde.junit;


import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.postgresql.ds.PGSimpleDataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for PR 4 ({@link VardeTester} & {@link VardeExtension#withDataSource}):
 * - drain() jumping simulated DB clock past long delays and exponential retry backoffs
 * - claimOnly() / drainOnly() isolating one hop of a multi-topic pipeline
 * - deliverTwice() rolling back completion, CommitHooks, and staged pushes on first delivery
 * - push capture assertions (direct + staged, excluding rolled-back pushes)
 * - VardeExtension.withDataSource() sharing an externally managed DataSource
 */
class VardeTesterTest {

    static final TopicRef<String> RETRY_DELAY_TOPIC = TopicRef.of("tester-retry-delay", String.class);
    interface RetryDelayTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return RETRY_DELAY_TOPIC; }
    }

    static final TopicRef<String> ALWAYS_DEAD_TOPIC = TopicRef.of("tester-always-dead", String.class);
    interface AlwaysDeadTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ALWAYS_DEAD_TOPIC; }
    }

    static final TopicRef<String> STEP1_TOPIC = TopicRef.of("tester-step-1", String.class);
    interface Step1Topic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return STEP1_TOPIC; }
    }

    static final TopicRef<String> STEP2_TOPIC = TopicRef.of("tester-step-2", String.class);
    interface Step2Topic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return STEP2_TOPIC; }
    }

    static final TopicRef<String> IDEMPOTENT_TOPIC = TopicRef.of("tester-idempotent", String.class);
    interface IdempotentTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return IDEMPOTENT_TOPIC; }
    }

    static final TopicRef<String> SENDS_EMAIL_TOPIC = TopicRef.of("tester-sends-email", String.class);
    interface SendsEmailTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return SENDS_EMAIL_TOPIC; }
    }

    static final TopicRef<String> EXT_DS_TOPIC = TopicRef.of("ext-ds-topic", String.class);
    interface ExtDsTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return EXT_DS_TOPIC; }
    }

    private final AtomicInteger retryDelayCalls = new AtomicInteger();
    private final List<String> step1Handled = new CopyOnWriteArrayList<>();
    private final List<String> step2Handled = new CopyOnWriteArrayList<>();
    private final List<String> idempotentKeys = new CopyOnWriteArrayList<>();
    private final List<Integer> idempotentFailures = new CopyOnWriteArrayList<>();
    private final AtomicInteger emailsSent = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .handler(new RetryDelayTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(30), Duration.ofMinutes(5))
                        .attempts(3).withJitter(0.0));
            }

            @Override
            public Decision handle(Task<String> task) {
                if (retryDelayCalls.incrementAndGet() < 3) {
                    return Decision.retry(new RuntimeException("transient"));
                }
                return Decision.success();
            }
        })
        .handler(new AlwaysDeadTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                    .retryPolicy(RetryPolicy.exponential(Duration.ofMinutes(1), Duration.ofMinutes(5))
                        .attempts(2).withJitter(0.0));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.retry(new RuntimeException("permanent"));
            }
        })
        .handler(new Step1Topic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                step1Handled.add(task.payload());
                task.push(STEP2_TOPIC, task.identifier(), "from-step-1:" + task.payload());
                return Decision.success();
            }
        })
        .handler(new Step2Topic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                step2Handled.add(task.payload());
                return Decision.success();
            }
        })
        .handler(new IdempotentTopic() {
            @Override
            public void configure(TopicOptions.Builder o) {
                o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                idempotentKeys.add(task.idempotencyKey());
                idempotentFailures.add(task.failures());
                task.onCommit(conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "INSERT INTO public.idempotent_ledger (ident) VALUES (?)")) {
                        ps.setString(1, task.identifier());
                        ps.executeUpdate();
                    }
                });
                task.push(STEP2_TOPIC, task.identifier(), "after-idempotent");
                return Decision.success();
            }
        })
        .handler(new SendsEmailTopic() {
            @Override
            public Decision handle(Task<String> task) {
                emailsSent.incrementAndGet(); // outside the transaction, so a second delivery sends it again
                return Decision.success();
            }
        })
    );

    @Test
    void closeDetachesPushCaptureAndFailureInjectionWithoutStoppingTheEngine() {
        VardeTester second = VardeTester.of(ext.varde());
        second.failNext(STEP2_TOPIC, 1);
        second.close();
        second.close();

        ext.varde().push(TaskDraft.of(STEP2_TOPIC, "after-close", "x"));
        ext.tester().drain(STEP2_TOPIC);

        ext.tester().assertSucceeded(STEP2_TOPIC, "after-close");
        assertThat(step2Handled).containsExactly("x");
        assertThat(second.pendingInjectedFailures(STEP2_TOPIC)).isEqualTo(1);
        assertThat(second.captured()).isEmpty();
        assertThat(ext.tester().pushedIdentifiers(STEP2_TOPIC)).containsExactly("after-close");
    }

    @Test
    void resetRunsAfterResetHooksOnceTasksAreGone() {
        VardeTester tester = ext.tester();
        VardeAdmin admin = ext.varde().admin();
        admin.topic(ALWAYS_DEAD_TOPIC).pause();
        ext.varde().push(TaskDraft.of(ALWAYS_DEAD_TOPIC, "before-reset", "x"));
        List<String> steps = new CopyOnWriteArrayList<>();
        tester.addResetHook(() -> steps.add("reset:ready=" + admin.topic(ALWAYS_DEAD_TOPIC).stats().ready()));
        tester.addAfterResetHook(() -> steps.add("after:ready=" + admin.topic(ALWAYS_DEAD_TOPIC).stats().ready()));

        tester.reset();

        assertThat(steps).containsExactly("reset:ready=1", "after:ready=0");
    }

    @Test
    void resetWipesTaskStateCapturesDeliverTwiceAndClockWithoutFencingTheNode() throws Exception {
        VardeTester tester = ext.tester();
        VardeAdmin admin = ext.varde().admin();
        ext.varde().push(TaskDraft.of(ALWAYS_DEAD_TOPIC, "d-1", "boom"));
        tester.drain(ALWAYS_DEAD_TOPIC);
        // Pause before draining: drainOnly releases its hold on Step2Topic when it returns
        admin.topic(STEP2_TOPIC).pause();
        admin.topic(STEP1_TOPIC).setConcurrency(3);
        ext.varde().push(TaskDraft.of(STEP1_TOPIC, "s-1", "one"));
        tester.drainOnly(STEP1_TOPIC);
        ext.varde().push(TaskDraft.builder(RETRY_DELAY_TOPIC, "later").payload("x").delay(Duration.ofDays(2)).build());
        tester.deliverTwice(STEP1_TOPIC);
        assertThat(admin.topic(ALWAYS_DEAD_TOPIC).stats().deadLetter()).isEqualTo(1);
        assertThat(admin.topic(STEP2_TOPIC).stats().ready()).isEqualTo(1);
        assertThat(ext.clockOffset()).isPositive();

        tester.reset();

        for (TopicRef<String> topic : List.of(
            RETRY_DELAY_TOPIC, ALWAYS_DEAD_TOPIC, STEP1_TOPIC, STEP2_TOPIC)) {
            assertThat(admin.topic(topic).stats()).isEqualTo(new TopicStats(0, 0, 0, 0, 0));
            assertThat(admin.topic(topic).recentOutcomes(10)).isEmpty();
        }
        assertThat(admin.cluster().topics()).noneMatch(TopicInfo::paused);
        assertThat(admin.cluster().concurrencies()).isEmpty();
        assertThat(tester.captured()).isEmpty();
        assertThat(ext.clockOffset()).isZero();

        // deliverTwice was cleared: the handler runs once and the downstream topic was resumed
        ext.varde().push(TaskDraft.of(STEP1_TOPIC, "s-2", "two"));
        tester.drain(STEP1_TOPIC);
        tester.drain(STEP2_TOPIC);
        assertThat(step1Handled).containsExactly("one", "two");
        assertThat(step2Handled).containsExactly("from-step-1:two");

        // Lease followed the clock back: still alive after several heartbeats
        Thread.sleep(700);
        assertThat(((io.github.khopland.varde.engine.VardeEngine) ext.varde()).isHealthy()).isTrue();
    }

    @Test
    void drainAdvancesClockAcrossLongDelayAndRetryBackoffs() {
        long t0 = System.nanoTime();
        ext.varde().push(TaskDraft.builder(RETRY_DELAY_TOPIC, "r-1")
            .payload("delayed")
            .delay(Duration.ofHours(1))
            .build());

        TopicStats stats = ext.tester().drain(RETRY_DELAY_TOPIC, Duration.ofSeconds(10));
        Duration wallElapsed = Duration.ofNanos(System.nanoTime() - t0);

        assertThat(stats).isEqualTo(new TopicStats(0, 0, 0, 0, 0));
        assertThat(retryDelayCalls.get()).isEqualTo(3);
        // 1h delay + 30s backoff + 60s backoff simulated well under real-time
        assertThat(wallElapsed).isLessThan(Duration.ofSeconds(10));
        assertThat(ext.clockOffset()).isGreaterThanOrEqualTo(Duration.ofHours(1).plusSeconds(85));
    }

    @Test
    void drainStopsCleanlyOnDeadLettersAndPausedTopics() {
        ext.varde().push(TaskDraft.of(ALWAYS_DEAD_TOPIC, "d-1", "boom"));
        TopicStats deadStats = ext.tester().drain(ALWAYS_DEAD_TOPIC, Duration.ofSeconds(5));
        assertThat(deadStats.deadLetter()).isEqualTo(1);
        assertThat(deadStats.ready()).isZero();
        assertThat(deadStats.scheduled()).isZero();

        ext.varde().admin().topic(STEP2_TOPIC).pause();
        ext.varde().push(TaskDraft.of(STEP2_TOPIC, "p-1", "held"));
        TopicStats pausedStats = ext.tester().drain(STEP2_TOPIC, Duration.ofSeconds(5));
        assertThat(pausedStats.ready()).isEqualTo(1);
    }

    @Test
    void claimOnlyAndDrainOnlyIsolateOneStageOfMultiTopicPipeline() {
        VardeTester tester = ext.tester();

        try (VardeTester.Hold _ = tester.claimOnly(STEP1_TOPIC)) {
            ext.varde().push(TaskDraft.of(STEP1_TOPIC, "o-1", "one"));
            tester.drain(STEP1_TOPIC);

            assertThat(step1Handled).containsExactly("one");
            assertThat(step2Handled).isEmpty();
            assertThat(ext.varde().admin().topic(STEP2_TOPIC).stats().ready()).isEqualTo(1);
            tester.assertPushed(STEP2_TOPIC, 1);
            assertThat(tester.pushedPayloads(STEP2_TOPIC)).containsExactly("from-step-1:one");
        }

        // Once the Hold closes, Step2Topic resumes and processes the queued downstream task
        tester.drain(STEP2_TOPIC);
        assertThat(step2Handled).containsExactly("from-step-1:one");

        // drainOnly convenience also isolates Step1Topic
        tester.clearCaptured();
        try (VardeTester.Hold _ = tester.claimOnly(STEP1_TOPIC)) {
            ext.varde().push(TaskDraft.of(STEP1_TOPIC, "o-2", "two"));
            tester.drainOnly(STEP1_TOPIC);
            assertThat(step2Handled).containsExactly("from-step-1:one");
            tester.assertPushed(STEP1_TOPIC, 1);
            tester.assertPushed(STEP2_TOPIC, 1);
        }
        tester.awaitIdle();
        assertThat(step2Handled).containsExactly("from-step-1:one", "from-step-1:two");
    }

    @Test
    void deliverTwiceRollsBackFirstCommitHookAndStagedPushThenCommitsOnceOnSecondDelivery() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE public.idempotent_ledger (id serial PRIMARY KEY, ident text NOT NULL)");
        }

        VardeTester tester = ext.tester();
        tester.deliverTwice(IDEMPOTENT_TOPIC);
        try {
            ext.varde().push(TaskDraft.of(IDEMPOTENT_TOPIC, "idem-1", "x"));
            tester.drain(IDEMPOTENT_TOPIC);
            tester.drain(STEP2_TOPIC);
        } finally {
            tester.deliverOnce(IDEMPOTENT_TOPIC);
        }

        // Handler ran TWICE with identical idempotencyKey and failures == 0
        assertThat(idempotentKeys).hasSize(2);
        assertThat(idempotentKeys.get(0)).isEqualTo(idempotentKeys.get(1));
        assertThat(idempotentFailures).containsExactly(0, 0);

        // CommitHook DB insert committed ONCE (first delivery was rolled back!)
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM public.idempotent_ledger WHERE ident = 'idem-1'");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);
        }

        // Staged downstream push committed ONCE (first delivery was rolled back!)
        tester.assertPushed(STEP2_TOPIC, 1);
        assertThat(step2Handled).containsExactly("after-idempotent");
    }

    @Test
    void assertIdempotentRunsTheHandlerTwiceWithOneKeyAndChecksEffectsHappenedOnce() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE public.idempotent_ledger (id serial PRIMARY KEY, ident text NOT NULL)");
        }
        VardeTester tester = ext.tester();

        TaskSummary task = tester.assertIdempotent(IDEMPOTENT_TOPIC, "idem-2", "x",
            () -> assertThat(ledgerRows("idem-2")).isEqualTo(1));

        assertThat(task.state()).isEqualTo("succeeded");
        assertThat(idempotentKeys).hasSize(2).first().isEqualTo(idempotentKeys.get(1));
        tester.assertPushed(STEP2_TOPIC, 1);

        // Only that task was delivered twice
        ext.varde().push(TaskDraft.of(IDEMPOTENT_TOPIC, "idem-3", "x"));
        tester.drain(IDEMPOTENT_TOPIC);
        assertThat(idempotentKeys).hasSize(3);
    }

    @Test
    void assertIdempotentFailsWhenAnEffectHappensTwice() {
        VardeTester tester = ext.tester();

        assertThatThrownBy(() -> tester.assertIdempotent(SENDS_EMAIL_TOPIC, "mail-1", "hello",
            () -> assertThat(emailsSent).hasValue(1)))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Task 'mail-1' on 'tester-sends-email' is not idempotent")
            .hasMessageContaining("second delivery");
        assertThat(emailsSent).hasValue(2);
    }

    @Test
    void simulatedCrashNeedsANewTask() {
        VardeTester tester = ext.tester();
        TaskDraft<String> draft = TaskDraft.builder(SENDS_EMAIL_TOPIC, "mail-2").payload("x")
            .dedupKey("mail-2", Duration.ofHours(1)).build();
        tester.runWithSimulatedCrashBeforeCommit(draft);
        assertThat(emailsSent).hasValue(2);

        assertThatThrownBy(() -> tester.runWithSimulatedCrashBeforeCommit(draft))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("was DEDUPLICATED");
    }

    private int ledgerRows(String ident) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM public.idempotent_ledger WHERE ident = ?")) {
            ps.setString(1, ident);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    @Test
    void pushCaptureIgnoresRolledBackTransactionsAndSupportsAssertions() throws Exception {
        VardeTester tester = ext.tester();
        tester.assertNothingPushed(STEP2_TOPIC);

        // Explicit-connection push that rolls back (never calls afterCommit) -> NOT captured
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            ext.varde().on(conn).push(TaskDraft.of(STEP2_TOPIC, "rolled-back", "x"));
            conn.rollback();
        }
        tester.assertNothingPushed(STEP2_TOPIC);

        // Committed push IS captured
        ext.varde().push(TaskDraft.of(STEP2_TOPIC, "committed-1", "hello"));
        tester.assertPushed(STEP2_TOPIC, 1);
        assertThat(tester.pushedIdentifiers(STEP2_TOPIC)).containsExactly("committed-1");
        assertThat(tester.pushedPayloads(STEP2_TOPIC)).containsExactly("hello");
        assertThatThrownBy(() -> tester.assertPushed(STEP2_TOPIC, 2))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("committed-1");
    }

    @Test
    void withDataSourceUsesExternallyManagedPoolWithoutClosingIt() throws Exception {
        List<String> handled = new CopyOnWriteArrayList<>();

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource externalPool = db.newPool(4)) {

            VardeExtension externalExt = VardeExtension.withDataSource(externalPool)
                .configure(b -> b.handler(new ExtDsTopic() {
                    @Override
                    public void configure(TopicOptions.Builder o) {
                        o.pollInterval(Duration.ofMillis(20));
                    }

                    @Override
                    public Decision handle(Task<String> task) {
                        handled.add(task.payload());
                        return Decision.success();
                    }
                }));

            externalExt.beforeEach(null);
            try {
                assertThat(externalExt.dataSource()).isSameAs(externalPool);
                externalExt.varde().push(TaskDraft.of(EXT_DS_TOPIC, "k1", "shared"));
                externalExt.tester().drain(EXT_DS_TOPIC);
                assertThat(handled).containsExactly("shared");
            } finally {
                externalExt.afterEach(null);
            }

            // Caller-managed pool must still be open after afterEach!
            assertThat(externalPool.isClosed()).isFalse();
        }
    }
    @Test
    void drainEndsWhereEachLookAtTheDatabaseTakesLong() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase database = EmbeddedVardePostgres.createDatabase()) {
            PGSimpleDataSource slow = new PGSimpleDataSource() {
                @Override
                public Connection getConnection() throws SQLException {
                    LockSupport.parkNanos(20_000_000); // longer than drain waits between two looks at the workers
                    return super.getConnection();
                }
            };
            slow.setUrl(database.dataSource().getJdbcUrl());
            slow.setUser("postgres");
            List<String> handled = new CopyOnWriteArrayList<>();
            try (Varde varde = Varde.builder(slow).handler((ExtDsTopic) task -> {
                handled.add(task.payload());
                return Decision.success();
            }).build()) {
                varde.start();
                try (VardeTester tester = VardeTester.of(varde)) {
                    varde.push(EXT_DS_TOPIC, "k", "slow");
                    tester.drain(EXT_DS_TOPIC);
                    assertThat(handled).containsExactly("slow");
                }
            }
        }
    }

    @Test
    void drainingATopicThatDoesNotExistFails() {
        assertThatThrownBy(() -> ext.tester().drain("no-such-topic"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("There is no topic no-such-topic, only [");
    }
}
