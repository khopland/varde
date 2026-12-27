package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Claiming the next batch together with the previous batch's completion stays on for topics with
 * commit hooks, staged pushes and claim gates, and stays off after failures.
 *
 * <p>Each topic has one worker slot ({@code concurrency == batchSize}), so after the first claim every
 * further batch can only arrive through the completion that came before it.
 */
class CompleteAndClaimTest {

    static final TopicRef<String> HOOKED_TOPIC = TopicRef.of("e1-hooked", String.class);
    interface HookedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HOOKED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    static final TopicRef<String> DOWNSTREAM_TOPIC = TopicRef.of("e1-downstream", String.class);
    interface DownstreamTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DOWNSTREAM_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 10);
        }
    }

    static final TopicRef<String> LIMITED_TOPIC = TopicRef.of("e1-limited", String.class);
    interface LimitedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return LIMITED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    static final TopicRef<String> GATED_TOPIC = TopicRef.of("e1-gated", String.class);
    interface GatedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return GATED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    static final TopicRef<String> FAILING_TOPIC = TopicRef.of("e1-failing", String.class);
    interface FailingTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return FAILING_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(5).concurrency(5).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(2));
        }
    }

    static final TopicRef<String> PLAIN_TOPIC = TopicRef.of("e1-plain", String.class);
    interface PlainTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return PLAIN_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    private final AtomicInteger limitInUse = new AtomicInteger();
    private final TopicExtension limit = new TopicExtension() {
        private final java.util.concurrent.Semaphore permits = new java.util.concurrent.Semaphore(3);

        @Override public String name() { return "test-limit"; }
        @Override public boolean appliesTo(String topic, TopicOptions options) { return topic.equals("e1-limited"); }
        @Override public ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override public ClaimPermit beforeClaim(int maxTasks) {
                    int n = 0;
                    while (n < maxTasks && permits.tryAcquire()) {
                        n++;
                    }
                    if (n == 0) {
                        return ClaimPermit.defer(Duration.ofMillis(10));
                    }
                    limitInUse.addAndGet(n);
                    return ClaimPermit.allow(n);
                }
                @Override public void afterClaim(int allowed, int claimed) {
                    int unused = allowed - claimed;
                    if (unused > 0) {
                        permits.release(unused);
                        limitInUse.addAndGet(-unused);
                    }
                }
                @Override public void onBatchFinished(int claimed) {
                    if (claimed > 0) {
                        permits.release(claimed);
                        limitInUse.addAndGet(-claimed);
                    }
                }
            };
        }
    };
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();

    /** Allows up to 4 per claim and records every beforeClaim / afterClaim pair. */
    private final List<String> gateLog = new CopyOnWriteArrayList<>();
    private final AtomicInteger gateOutstanding = new AtomicInteger();
    private final TopicExtension recordingGate = new TopicExtension() {
        @Override
        public String name() {
            return "recording-gate";
        }

        @Override
        public boolean appliesTo(String topic, TopicOptions options) {
            return topic.equals("e1-gated");
        }

        @Override
        public @Nullable ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override
                public ClaimPermit beforeClaim(int maxTasks) {
                    gateOutstanding.incrementAndGet();
                    return ClaimPermit.allow(Math.min(4, maxTasks));
                }

                @Override
                public void afterClaim(int allowed, int claimed) {
                    gateOutstanding.decrementAndGet();
                    gateLog.add(allowed + ":" + claimed);
                }
            };
        }
    };

    private static void oneSlot(TopicOptions.Builder o, int batchSize) {
        o.batchSize(batchSize).concurrency(batchSize).pollInterval(Duration.ofMillis(20));
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .extension(limit)
        .extension(recordingGate)
        .handler((HookedTopic) task -> {
            task.onCommit(conn -> {
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO hooked (identifier) VALUES (?)")) {
                    ps.setString(1, task.identifier());
                    ps.executeUpdate();
                }
            });
            task.push(DOWNSTREAM_TOPIC, task.identifier(), task.payload());
            return Decision.success();
        })
        .handler((DownstreamTopic) _ -> Decision.success())
        .handler((LimitedTopic) _ -> {
            int now = running.incrementAndGet();
            maxRunning.accumulateAndGet(now, Math::max);
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                running.decrementAndGet();
            }
            return Decision.success();
        })
        .handler((GatedTopic) _ -> Decision.success())
        .handler((FailingTopic) _ -> Decision.retry(new IllegalStateException("down")))
        .handler((PlainTopic) _ -> Decision.success()));

    private VardeEngine engine() {
        return (VardeEngine) ext.varde();
    }

    private void push(TopicRef<String> topic, int count) {
        String name = topic.name();
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.of(topic, name + "-" + i, "p" + i));
        }
        ext.varde().pushAll(drafts);
    }

    @Test
    void plainTopicPrefetchesEveryBatchAfterTheFirst() {
        push(PLAIN_TOPIC, 20);

        ext.tester().drain(PLAIN_TOPIC);

        assertThat(ext.varde().admin().topic(PLAIN_TOPIC).stats().ready()).isZero();
    }

    @Test
    void commitHooksAndStagedPushesKeepPrefetchingAndCommitWithTheClaim() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE hooked (identifier text PRIMARY KEY)");
        }
        push(HOOKED_TOPIC, 20);

        ext.tester().drain(HOOKED_TOPIC);

        assertThat(ext.varde().admin().topic(DOWNSTREAM_TOPIC).stats().ready()).isEqualTo(20);
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM hooked")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(20);
        }
        assertThat(ext.varde().admin().topic(HOOKED_TOPIC).stats().deadLetter()).isZero();
    }

    @Test
    void nodeTaskLimitStillCapsWorkWhilePrefetching() {
        push(LIMITED_TOPIC, 20);

        ext.tester().drain(LIMITED_TOPIC);

        assertThat(ext.varde().admin().topic(LIMITED_TOPIC).stats().ready()).isZero();
        assertThat(maxRunning.get()).isBetween(1, 3);
        assertThat(limitInUse.get()).isZero();
    }

    @Test
    void claimGatesAreAskedBeforeEveryPrefetchAndSeeWhatWasClaimed() {
        push(GATED_TOPIC, 10);

        ext.tester().drain(GATED_TOPIC);

        assertThat(gateOutstanding).hasValue(0);
        assertThat(gateLog.getFirst()).isEqualTo("4:4");
        assertThat(gateLog).allMatch(entry -> entry.charAt(0) <= '4' && entry.charAt(2) <= entry.charAt(0));
        assertThat(gateLog.stream().mapToInt(entry -> entry.charAt(2) - '0').sum()).isEqualTo(10);
    }

    @Test
    void batchesWithFailuresDoNotPrefetch() {
        push(FAILING_TOPIC, 10);

        ext.tester().drain(FAILING_TOPIC);

        assertThat(ext.varde().admin().topic(FAILING_TOPIC).stats().deadLetter()).isEqualTo(10);
    }
}
