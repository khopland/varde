package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link VardeExtension#manualProcessing()}: workers only claim inside {@code drain}, {@code drainOnly}
 * or a {@code claimOnly} hold, so intermediate state can be asserted without racing them.
 */
class ManualProcessingTest {

    static final TopicRef<String> UP_TOPIC = TopicRef.of("manual-up", String.class);
    interface UpTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return UP_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fast(o);
        }
    }

    static final TopicRef<String> DOWN_TOPIC = TopicRef.of("manual-down", String.class);
    interface DownTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DOWN_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fast(o);
        }
    }

    static final TopicRef<String> FLAKY_TOPIC = TopicRef.of("manual-flaky", String.class);
    interface FlakyTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FLAKY_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            fast(o);
        }
    }

    private static void fast(TopicOptions.Builder o) {
        o.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(10));
    }

    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((UpTopic) task -> {
            handled.add("up:" + task.payload());
            task.push(DOWN_TOPIC, task.identifier(), task.payload());
            return Decision.success();
        })
        .handler((DownTopic) task -> {
            handled.add("down:" + task.payload());
            return Decision.success();
        })
        .handler((FlakyTopic) task -> {
            handled.add("flaky:" + task.failures());
            return task.failures() == 0
                ? Decision.retryAfter(Duration.ofMinutes(10), new IllegalStateException("first attempt"))
                : Decision.success();
        }));

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    private String dbState() {
        StringBuilder sb = new StringBuilder("clockOffset=" + ext.clockOffset() + "\n");
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            for (String sql : List.of(
                "SELECT task_id, CASE WHEN node_id IS NOT NULL THEN 1 ELSE stage END AS state, claims, failures, lease_requeues, run_at, node_id, now() AS db_now FROM varde.run_queue",
                "SELECT task_id, outcome, claims, failures, completed_at FROM varde.task_outcome",
                "SELECT id, heartbeat_at, expires_at, stopped_at FROM varde.node")) {
                try (ResultSet rs = st.executeQuery(sql)) {
                    int cols = rs.getMetaData().getColumnCount();
                    while (rs.next()) {
                        for (int i = 1; i <= cols; i++) {
                            sb.append(rs.getMetaData().getColumnLabel(i)).append('=').append(rs.getObject(i)).append(' ');
                        }
                        sb.append('\n');
                    }
                }
            }
        } catch (SQLException e) {
            sb.append("(state query failed: ").append(e.getMessage()).append(')');
        }
        return sb.toString();
    }

    @Test
    void nothingRunsUntilTheTestDrainsTheTopic() throws Exception {
        assertThat(ext.tester().isManualProcessing()).isTrue();
        ext.varde().push(TaskDraft.of(UP_TOPIC, "a", "a"));

        // Pushes wake the workers and they poll every 10 ms, but every topic is held
        Thread.sleep(300);
        ext.tester().awaitIdle();
        assertThat(handled).isEmpty();
        assertThat(admin().topic(UP_TOPIC).stats()).isEqualTo(new TopicStats(1, 0, 0, 0, 0));
    }

    @Test
    void drainRunsOnlyTheDrainedTopicAndDownstreamWorkStaysQueued() throws Exception {
        ext.varde().push(TaskDraft.of(UP_TOPIC, "a", "a"));
        ext.tester().drain(UP_TOPIC);
        assertThat(handled).containsExactly("up:a");

        Thread.sleep(300);
        assertThat(handled).containsExactly("up:a");
        assertThat(admin().topic(DOWN_TOPIC).stats()).isEqualTo(new TopicStats(1, 0, 0, 0, 0));

        ext.tester().drain(DOWN_TOPIC);
        assertThat(handled).containsExactly("up:a", "down:a");
    }

    @Test
    void retriesWaitForTheNextDrainEvenAfterTheClockMoves() throws Exception {
        ext.varde().push(TaskDraft.of(FLAKY_TOPIC, "f", "f"));
        try (VardeTester.Hold _ = ext.tester().claimOnly(FLAKY_TOPIC)) {
            ext.tester().awaitIdle();
        }
        // Seen once in ~460 CPU-starved runs: the retry ran again at once despite its 10 min delay.
        // Dump the row so the next occurrence shows whether run_at, the clock or the node was off.
        assertThat(handled).as(this::dbState).containsExactly("flaky:0");

        // The retry becomes due, housekeeping promotes it to ready, but nobody claims it unasked
        ext.advanceClock(Duration.ofMinutes(11));
        Thread.sleep(300);
        assertThat(handled).as(this::dbState).containsExactly("flaky:0");
        assertThat(admin().topic(FLAKY_TOPIC).stats().ready()).isEqualTo(1);

        ext.tester().drain(FLAKY_TOPIC);
        assertThat(handled).containsExactly("flaky:0", "flaky:1");
    }

    /** Or else the claim goes on after the task it got last. Only for a tenth of a second, so a slow machine may need some tries. */
    @Test
    void aStepFindsARetryThatIsDueAlthoughAClaimHasPassedIt() {
        for (int i = 0; i < 10; i++) {
            ext.varde().push(TaskDraft.of(FLAKY_TOPIC, "k" + i, "x"));
            assertThat(ext.tester().step(FLAKY_TOPIC)).as("the first attempt").isEqualTo(1);
            ext.tester().advanceClock(Duration.ofMinutes(11));
            assertThat(ext.tester().step(FLAKY_TOPIC)).as("the retry").isEqualTo(1);
        }
    }

    @Test
    void resetKeepsManualModeAndCanBeSwitchedOff() throws Exception {
        ext.varde().push(TaskDraft.of(UP_TOPIC, "a", "a"));
        ext.tester().reset();
        assertThat(ext.tester().isManualProcessing()).isTrue();

        ext.varde().push(TaskDraft.of(UP_TOPIC, "b", "b"));
        Thread.sleep(300);
        assertThat(handled).isEmpty();

        // Back to background processing: the queued task now runs without a drain
        ext.tester().setManualProcessing(false);
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (handled.size() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(handled).containsExactly("up:b", "down:b");
    }
}
