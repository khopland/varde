package io.github.khopland.varde.junit;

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
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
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

    @VardeName("e1-hooked")
    interface HookedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    @VardeName("e1-downstream")
    interface DownstreamTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 10);
        }
    }

    @VardeName("e1-limited")
    interface LimitedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    @VardeName("e1-gated")
    interface GatedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            oneSlot(o, 5);
        }
    }

    @VardeName("e1-failing")
    interface FailingTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(5).concurrency(5).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(2));
        }
    }

    @VardeName("e1-plain")
    interface PlainTopic extends TopicHandler<String> {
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
            task.push(DownstreamTopic.class, task.identifier(), task.payload());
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

    private void push(Class<? extends TopicSpec<String>> topic, int count) {
        String name = SpecResolver.topicName(topic);
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            drafts.add(TaskDraft.of(topic, name + "-" + i, "p" + i));
        }
        ext.varde().pushAll(drafts);
    }

    @Test
    void plainTopicPrefetchesEveryBatchAfterTheFirst() {
        push(PlainTopic.class, 20);

        ext.tester().drain(PlainTopic.class);

        assertThat(ext.varde().admin().stats(PlainTopic.class).ready()).isZero();
        assertThat(engine().testHooks().prefetchedCount("e1-plain")).isEqualTo(15);
    }

    @Test
    void commitHooksAndStagedPushesKeepPrefetchingAndCommitWithTheClaim() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE hooked (identifier text PRIMARY KEY)");
        }
        push(HookedTopic.class, 20);

        ext.tester().drain(HookedTopic.class);

        assertThat(engine().testHooks().prefetchedCount("e1-hooked")).isEqualTo(15);
        assertThat(ext.varde().admin().stats(DownstreamTopic.class).ready()).isEqualTo(20);
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM hooked")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(20);
        }
        assertThat(ext.varde().admin().stats(HookedTopic.class).deadLetter()).isZero();
    }

    @Test
    void nodeTaskLimitStillCapsWorkWhilePrefetching() {
        push(LimitedTopic.class, 20);

        ext.tester().drain(LimitedTopic.class);

        assertThat(ext.varde().admin().stats(LimitedTopic.class).ready()).isZero();
        assertThat(engine().testHooks().prefetchedCount("e1-limited")).isEqualTo(17);
        assertThat(maxRunning.get()).isBetween(1, 3);
        assertThat(limitInUse.get()).isZero();
    }

    @Test
    void claimGatesAreAskedBeforeEveryPrefetchAndSeeWhatWasClaimed() {
        push(GatedTopic.class, 10);

        ext.tester().drain(GatedTopic.class);

        assertThat(gateOutstanding).hasValue(0);
        assertThat(engine().testHooks().prefetchedCount("e1-gated")).isEqualTo(6);
        // first claim 4, prefetches 4 and 2, then an empty prefetch ends the run
        assertThat(gateLog).startsWith("4:4", "4:4", "4:2", "4:0");
    }

    @Test
    void batchesWithFailuresDoNotPrefetch() {
        push(FailingTopic.class, 10);

        ext.tester().drain(FailingTopic.class);

        assertThat(ext.varde().admin().stats(FailingTopic.class).deadLetter()).isEqualTo(10);
        assertThat(engine().testHooks().prefetchedCount("e1-failing")).isZero();
    }
}
