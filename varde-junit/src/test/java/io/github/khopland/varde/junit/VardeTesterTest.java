package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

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

    private static final TopicRef<String> RETRY_DELAY = TopicRef.of("tester-retry-delay", String.class);
    private static final TopicRef<String> ALWAYS_DEAD = TopicRef.of("tester-always-dead", String.class);
    private static final TopicRef<String> STEP_1 = TopicRef.of("tester-step-1", String.class);
    private static final TopicRef<String> STEP_2 = TopicRef.of("tester-step-2", String.class);
    private static final TopicRef<String> IDEMPOTENT = TopicRef.of("tester-idempotent", String.class);

    private final AtomicInteger retryDelayCalls = new AtomicInteger();
    private final List<String> step1Handled = new CopyOnWriteArrayList<>();
    private final List<String> step2Handled = new CopyOnWriteArrayList<>();
    private final List<String> idempotentKeys = new CopyOnWriteArrayList<>();
    private final List<Integer> idempotentFailures = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .topic(RETRY_DELAY, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(30), Duration.ofMinutes(5))
                .attempts(3).withJitter(0.0))
            .build(), _ -> {
                if (retryDelayCalls.incrementAndGet() < 3) {
                    return Decision.retry(new RuntimeException("transient"));
                }
                return Decision.success();
            })
        .topic(ALWAYS_DEAD, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.exponential(Duration.ofMinutes(1), Duration.ofMinutes(5))
                .attempts(2).withJitter(0.0))
            .build(), _ -> Decision.retry(new RuntimeException("permanent")))
        .topic(STEP_1, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                step1Handled.add(task.payload());
                task.push(STEP_2, task.identifier(), "from-step-1:" + task.payload());
                return Decision.success();
            })
        .topic(STEP_2, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                step2Handled.add(task.payload());
                return Decision.success();
            })
        .topic(IDEMPOTENT, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), task -> {
                idempotentKeys.add(task.idempotencyKey());
                idempotentFailures.add(task.failures());
                task.onCommit(conn -> {
                    try (PreparedStatement ps = conn.prepareStatement(
                        "INSERT INTO public.idempotent_ledger (ident) VALUES (?)")) {
                        ps.setString(1, task.identifier());
                        ps.executeUpdate();
                    }
                });
                task.push(STEP_2, task.identifier(), "after-idempotent");
                return Decision.success();
            })
    );

    @Test
    void resetWipesTaskStateCapturesDeliverTwiceAndClockWithoutFencingTheNode() throws Exception {
        VardeTester tester = ext.tester();
        VardeAdmin admin = ext.varde().admin();
        ext.varde().push(TaskDraft.of(ALWAYS_DEAD, "d-1", "boom"));
        tester.drain(ALWAYS_DEAD);
        // Pause before draining: drainOnly releases its hold on STEP_2 when it returns
        admin.pause(STEP_2);
        ext.varde().push(TaskDraft.of(STEP_1, "s-1", "one"));
        tester.drainOnly(STEP_1);
        ext.varde().push(TaskDraft.builder(RETRY_DELAY, "later").payload("x").delay(Duration.ofDays(2)).build());
        tester.deliverTwice(STEP_1);
        assertThat(admin.stats(ALWAYS_DEAD).deadLetter()).isEqualTo(1);
        assertThat(admin.stats(STEP_2).ready()).isEqualTo(1);
        assertThat(ext.clockOffset()).isPositive();

        tester.reset();

        for (TopicRef<String> topic : List.of(RETRY_DELAY, ALWAYS_DEAD, STEP_1, STEP_2)) {
            assertThat(admin.stats(topic)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
            assertThat(admin.recentOutcomes(topic, 10)).isEmpty();
        }
        assertThat(admin.topics()).noneMatch(VardeAdmin.TopicInfo::paused);
        assertThat(tester.captured()).isEmpty();
        assertThat(ext.clockOffset()).isZero();

        // deliverTwice was cleared: the handler runs once and the downstream topic was resumed
        ext.varde().push(TaskDraft.of(STEP_1, "s-2", "two"));
        tester.drain(STEP_1);
        tester.drain(STEP_2);
        assertThat(step1Handled).containsExactly("one", "two");
        assertThat(step2Handled).containsExactly("from-step-1:two");

        // Lease followed the clock back: still alive after several heartbeats
        Thread.sleep(700);
        assertThat(((io.github.khopland.varde.engine.VardeEngine) ext.varde()).isHealthy()).isTrue();
    }

    @Test
    void drainAdvancesClockAcrossLongDelayAndRetryBackoffs() {
        long t0 = System.nanoTime();
        ext.varde().push(TaskDraft.builder(RETRY_DELAY, "r-1")
            .payload("delayed")
            .delay(Duration.ofHours(1))
            .build());

        VardeAdmin.TopicStats stats = ext.tester().drain(RETRY_DELAY, Duration.ofSeconds(10));
        Duration wallElapsed = Duration.ofNanos(System.nanoTime() - t0);

        assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
        assertThat(retryDelayCalls.get()).isEqualTo(3);
        // 1h delay + 30s backoff + 60s backoff simulated well under real-time
        assertThat(wallElapsed).isLessThan(Duration.ofSeconds(10));
        assertThat(ext.clockOffset()).isGreaterThanOrEqualTo(Duration.ofHours(1).plusSeconds(85));
    }

    @Test
    void drainStopsCleanlyOnDeadLettersAndPausedTopics() {
        ext.varde().push(TaskDraft.of(ALWAYS_DEAD, "d-1", "boom"));
        VardeAdmin.TopicStats deadStats = ext.tester().drain(ALWAYS_DEAD, Duration.ofSeconds(5));
        assertThat(deadStats.deadLetter()).isEqualTo(1);
        assertThat(deadStats.ready()).isZero();
        assertThat(deadStats.scheduled()).isZero();

        ext.varde().admin().pause(STEP_2);
        ext.varde().push(TaskDraft.of(STEP_2, "p-1", "held"));
        VardeAdmin.TopicStats pausedStats = ext.tester().drain(STEP_2, Duration.ofSeconds(5));
        assertThat(pausedStats.ready()).isEqualTo(1);
    }

    @Test
    void claimOnlyAndDrainOnlyIsolateOneStageOfMultiTopicPipeline() {
        VardeTester tester = ext.tester();

        try (VardeTester.Hold _ = tester.claimOnly(STEP_1)) {
            ext.varde().push(TaskDraft.of(STEP_1, "o-1", "one"));
            tester.drain(STEP_1);

            assertThat(step1Handled).containsExactly("one");
            assertThat(step2Handled).isEmpty();
            assertThat(ext.varde().admin().stats(STEP_2).ready()).isEqualTo(1);
            tester.assertPushed(STEP_2, 1);
            assertThat(tester.pushedPayloads(STEP_2)).containsExactly("from-step-1:one");
        }

        // Once the Hold closes, STEP_2 resumes and processes the queued downstream task
        tester.drain(STEP_2);
        assertThat(step2Handled).containsExactly("from-step-1:one");

        // drainOnly convenience also isolates STEP_1
        tester.clearCaptured();
        try (VardeTester.Hold _ = tester.claimOnly(STEP_1)) {
            ext.varde().push(TaskDraft.of(STEP_1, "o-2", "two"));
            tester.drainOnly(STEP_1);
            assertThat(step2Handled).containsExactly("from-step-1:one");
            tester.assertPushed(STEP_1, 1);
            tester.assertPushed(STEP_2, 1);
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
        tester.deliverTwice(IDEMPOTENT);
        try {
            ext.varde().push(TaskDraft.of(IDEMPOTENT, "idem-1", "x"));
            tester.drain(IDEMPOTENT);
            tester.drain(STEP_2);
        } finally {
            tester.deliverOnce(IDEMPOTENT);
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
        tester.assertPushed(STEP_2, 1);
        assertThat(step2Handled).containsExactly("after-idempotent");
    }

    @Test
    void pushCaptureIgnoresRolledBackTransactionsAndSupportsAssertions() throws Exception {
        VardeTester tester = ext.tester();
        tester.assertNothingPushed(STEP_2);

        // Explicit-connection push that rolls back (never calls afterCommit) -> NOT captured
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            ext.varde().on(conn).push(TaskDraft.of(STEP_2, "rolled-back", "x"));
            conn.rollback();
        }
        tester.assertNothingPushed(STEP_2);

        // Committed push IS captured
        ext.varde().push(TaskDraft.of(STEP_2, "committed-1", "hello"));
        tester.assertPushed(STEP_2, 1);
        assertThat(tester.pushedIdentifiers(STEP_2)).containsExactly("committed-1");
        assertThat(tester.pushedPayloads(STEP_2)).containsExactly("hello");
        assertThatThrownBy(() -> tester.assertPushed(STEP_2, 2))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("committed-1");
    }

    @Test
    void withDataSourceUsesExternallyManagedPoolWithoutClosingIt() throws Exception {
        TopicRef<String> extTopic = TopicRef.of("ext-ds-topic", String.class);
        List<String> handled = new CopyOnWriteArrayList<>();

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource externalPool = db.newPool(4)) {

            VardeExtension externalExt = VardeExtension.withDataSource(externalPool)
                .configure(b -> b.topic(extTopic,
                    TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build(),
                    task -> {
                        handled.add(task.payload());
                        return Decision.success();
                    }));

            externalExt.beforeEach(null);
            try {
                assertThat(externalExt.dataSource()).isSameAs(externalPool);
                externalExt.varde().push(TaskDraft.of(extTopic, "k1", "shared"));
                externalExt.tester().drain(extTopic);
                assertThat(handled).containsExactly("shared");
            } finally {
                externalExt.afterEach(null);
            }

            // Caller-managed pool must still be open after afterEach!
            assertThat(externalPool.isClosed()).isFalse();
        }
    }
}
