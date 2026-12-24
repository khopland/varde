package io.github.khopland.varde.resilience;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RateLimitTest {

    @VardeName("emails")
    interface EmailsTopic extends TopicSpec<String> {}

    @VardeName("rl-emails")
    interface RlEmailsTopic extends TopicSpec<String> {}

    @VardeName("rl-db-override")
    interface RlDbOverrideTopic extends TopicSpec<String> {}

    @VardeName("rl-across")
    interface RlAcrossTopic extends TopicSpec<String> {}

    @VardeName("rl-other")
    interface RlOtherTopic extends TopicSpec<String> {}

    @VardeName("rl-cross-node-wake")
    interface RlCrossNodeWakeTopic extends TopicSpec<String> {}

    @Test
    void grantsUpToTheTokensThenDefersUntilTheNextOneIsDue() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            assertThat(h.claim("emails", 4, 4).claimed()).isEqualTo(4);
            assertThat(h.claim("emails", 50, 50).claimed()).isEqualTo(6);

            ExtensionHarness.Claim empty = h.claim("emails", 10, 10);
            assertThat(empty.deferred()).isTrue();
            assertThat(empty.deferredFor()).isEqualTo(Duration.ofMillis(100));

            h.advanceClock(Duration.ofMillis(350));
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(3);
            // the half token left over counts toward the next one
            assertThat(h.claim("emails", 10, 10).deferredFor()).isEqualTo(Duration.ofMillis(50));
        }
    }

    @Test
    void withoutAcrossNodesEachNodeGetsTheWholeRate() {
        RateLimit limit = RateLimit.builder(12, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").liveNodes(3).start()) {
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(12);
            assertThat(limit.isAcrossNodes()).isFalse();
            assertThat(h.diagnostics().get("rate-limit")).doesNotContainKey("mode");
        }
    }

    @Test
    void updateChangesTheRateAtTheNextClaimAndWakesTheTopics() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").topic("sms").start()) {
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(10);
            h.claim("sms", 1, 1);
            h.clearWoken();
            h.advanceClock(Duration.ofMillis(500));

            limit.update(100, Duration.ofSeconds(1));

            assertThat(h.woken()).containsExactlyInAnyOrder("emails", "sms");
            assertThat(limit.permits()).isEqualTo(100);
            assertThat(limit.burst()).isEqualTo(100);  // no explicit burst: it follows permits
            assertThat(h.diagnostics().get("rate-limit")).containsEntry("rate", "100 per 1s, burst 100");
            // the half second before the change earned tokens at the old rate
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(5);
            h.advanceClock(Duration.ofMillis(100));
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(10);
        }
    }

    @Test
    void updateKeepsAnExplicitBurstAndALowerBurstCutsTheBucket() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).burst(8).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            assertThat(limit.available("emails")).isEqualTo(8);

            limit.update(20, Duration.ofMinutes(1));
            assertThat(limit.burst()).isEqualTo(8);
            assertThat(h.diagnostics().get("rate-limit")).containsEntry("rate", "20 per 1m, burst 8");

            limit.update(20, Duration.ofMinutes(1), 3);
            assertThat(limit.available("emails")).isEqualTo(3);
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(3);
            assertThat(h.claim("emails", 10, 10).deferredFor()).isEqualTo(Duration.ofSeconds(3));  // 20 a minute
        }
    }

    @Test
    void updateRejectsBadValuesAndKeepsTheOldRate() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).build();

        assertThatThrownBy(() -> limit.update(0, Duration.ofSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limit.update(5, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limit.update(5, Duration.ofSeconds(1), 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(limit.permits()).isEqualTo(10);
        assertThat(limit.per()).isEqualTo(Duration.ofSeconds(1));
        assertThat(limit.burst()).isEqualTo(10);
    }

    @Test
    void refundsTokensTheClaimDidNotUse() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            ExtensionHarness.Claim claim = h.claim("emails", 8, 3);

            assertThat(claim.allowed()).isEqualTo(8);
            assertThat(claim.claimed()).isEqualTo(3);
            assertThat(limit.available("emails")).isEqualTo(7);
            assertThat(h.diagnostics().get("rate-limit")).containsEntry("emails", "7/10 tokens");
        }
    }

    @Test
    void burstCapsTheBucketAndRefillNeverExceedsIt() {
        RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)).burst(5).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            assertThat(h.claim("emails", 50, 50).claimed()).isEqualTo(5);
            h.advanceClock(Duration.ofHours(1));
            assertThat(limit.available("emails")).isEqualTo(5);
        }
    }

    @Test
    void topicsHaveTheirOwnBucketUnlessShared() {
        RateLimit own = RateLimit.builder(3, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(own).topic("a").topic("b").start()) {
            assertThat(h.claim("a", 10, 10).claimed()).isEqualTo(3);
            assertThat(h.claim("b", 10, 10).claimed()).isEqualTo(3);
        }

        RateLimit shared = RateLimit.builder(3, Duration.ofSeconds(1)).shared().build();
        try (ExtensionHarness h = ExtensionHarness.of(shared).topic("a").topic("b").start()) {
            assertThat(h.claim("a", 2, 2).claimed()).isEqualTo(2);
            assertThat(h.claim("b", 10, 10).claimed()).isEqualTo(1);
            assertThat(h.claim("a", 10, 10).deferred()).isTrue();
            assertThat(h.diagnostics().get("rate-limit")).containsOnlyKeys("rate", "shared");
        }
    }

    @Test
    void acrossNodesWithoutADatabaseFallsBackToALocalBucketThatTracksTheTopic() {
        // Not started (or already closed): there is no DataSource, so claims use a local bucket.
        RateLimit limit = RateLimit.builder(2, Duration.ofHours(1)).shared().acrossNodes().build();
        ClaimGate a = Objects.requireNonNull(limit.claimGate("a", TopicOptions.builder().build()));

        assertThat(a.beforeClaim(10)).isEqualTo(ClaimPermit.allow(2));
        assertThat(a.beforeClaim(10)).isInstanceOf(ClaimPermit.Defer.class);
        // The deferred topic is "a", not the shared bucket's key, so a refund would wake the right topic.
        assertThat(limit.bucket("").waiting()).containsExactly("a");
    }

    @Test
    void refundedTokensWakeTheTopicsThatWereDeferredMeanwhile() {
        RateLimit limit = RateLimit.builder(10, Duration.ofHours(1)).shared().build();
        TopicOptions options = TopicOptions.builder().build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("a").topic("b").start()) {
            ClaimGate a = Objects.requireNonNull(limit.claimGate("a", options));
            ClaimGate b = Objects.requireNonNull(limit.claimGate("b", options));

            // a's claim holds every token while b looks; a finds nothing and gives them back
            assertThat(a.beforeClaim(10)).isEqualTo(ClaimPermit.allow(10));
            assertThat(a.beforeClaim(10)).isInstanceOf(ClaimPermit.Defer.class);
            assertThat(b.beforeClaim(10)).isInstanceOf(ClaimPermit.Defer.class);
            a.afterClaim(10, 0);
            // a has no work for its other workers either: waking it would start the same empty claim again
            assertThat(h.woken()).containsExactly("b");
            assertThat(b.beforeClaim(10)).isEqualTo(ClaimPermit.allow(10));

            // b did find work, so its own deferred workers may have some too
            assertThat(b.beforeClaim(10)).isInstanceOf(ClaimPermit.Defer.class);
            h.clearWoken();
            b.afterClaim(10, 4);
            assertThat(h.woken()).containsExactly("b");

            // nobody waits: a refund wakes no one
            h.clearWoken();
            h.claim("a", 2, 1);
            assertThat(h.woken()).isEmpty();
        }
    }

    @Test
    void askingForAnUnknownTopicDoesNotCreateABucket() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).burst(4).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            assertThat(limit.available("no-such-topic")).isEqualTo(4);
            assertThat(h.diagnostics().get("rate-limit")).containsOnlyKeys("rate");
        }
    }

    @Test
    void topicsLimitsWhereItApplies() {
        RateLimit limit = RateLimit.builder(1, Duration.ofSeconds(1)).topics(EmailsTopic.class).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").topic("sms").start()) {
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(1);
            assertThat(h.claim("sms", 10, 10).claimed()).isEqualTo(10);
        }
    }

    @Test
    void availableAndHasOverrideTakeTheTopicClass() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).burst(4).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").start()) {
            h.claim("emails", 3, 3);
            assertThat(limit.available(EmailsTopic.class)).isEqualTo(limit.available("emails")).isEqualTo(1);
            assertThat(limit.hasOverride(EmailsTopic.class)).isFalse();
        }
    }

    @Test
    void rejectsABlankName() {
        assertThatThrownBy(() -> RateLimit.builder(1, Duration.ofSeconds(1)).name(" "))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("blank");
    }

    @Test
    void rejectsBadSettings() {
        assertThatThrownBy(() -> RateLimit.builder(0, Duration.ofSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RateLimit.builder(1, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RateLimit.builder(1, Duration.ofSeconds(1)).burst(0)).isInstanceOf(IllegalArgumentException.class);
    }

    /** The harness follows the engine's gate contract: narrowing, first defer wins, reverse unwind. */
    @Test
    void harnessRunsGatesInOrderNarrowsAndUnwindsInReverse() {
        List<String> log = new ArrayList<>();
        RateLimit first = RateLimit.builder(4, Duration.ofSeconds(1)).name("first").build();
        RecordingGate second = new RecordingGate("second", log, 2);
        RecordingGate third = new RecordingGate("third", log, -1);

        try (ExtensionHarness h = ExtensionHarness.of(first, second, third).topic("t").start()) {
            log.clear();
            ExtensionHarness.Claim claim = h.claim("t", 10, 1);

            assertThat(claim.allowed()).isEqualTo(2);
            assertThat(log).containsExactly(
                "second.before(4)", "third.before(2)", "third.after(2,1)", "second.after(2,1)");
            // first allowed 4 and saw 1 claimed: 3 refunded
            assertThat(first.available("t")).isEqualTo(3);

            log.clear();
            third.deferNext = true;
            assertThat(h.claim("t", 10, 10).deferred()).isTrue();
            assertThat(log).containsExactly("second.before(3)", "third.before(2)", "second.after(2,0)");
            assertThat(first.available("t")).isEqualTo(3);
        }
    }

    @Test
    void harnessUsesItsOwnClockAndStartsAndClosesInOrder() {
        List<String> log = new ArrayList<>();
        RecordingGate a = new RecordingGate("a", log, -1);
        RecordingGate b = new RecordingGate("b", log, -1);
        Instant start = Instant.parse("2031-05-01T12:00:00Z");

        try (ExtensionHarness h = ExtensionHarness.of(a, b).at(start).topic("t").start()) {
            assertThat(a.startedAt).isEqualTo(start);
            h.advanceClock(Duration.ofMinutes(5));
            assertThat(h.now()).isEqualTo(start.plus(Duration.ofMinutes(5)));
            assertThatThrownBy(() -> h.claim("unknown", 1, 1)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(log).containsExactly("a.start", "b.start", "b.close", "a.close");
    }

    @Test
    void harnessFailsAGateThatReturnsNull() {
        TopicExtension broken = new TopicExtension() {
            @Override
            public String name() {
                return "broken";
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return new ClaimGate() {
                    @Override
                    @SuppressWarnings("NullAway")
                    public ClaimPermit beforeClaim(int maxTasks) {
                        return null;
                    }

                    @Override
                    public void afterClaim(int allowed, int claimed) {}
                };
            }
        };
        try (ExtensionHarness h = ExtensionHarness.of(broken).topic("t").start()) {
            assertThatThrownBy(() -> h.claim("t", 1, 1)).isInstanceOf(AssertionError.class).hasMessageContaining("null");
        }
    }

    /** The limit on a real engine: drain advances the virtual clock past each empty bucket. */
    @Nested
    class OnTheEngine {

        private final List<Instant> sentAt = new CopyOnWriteArrayList<>();
        private final RateLimit limit = RateLimit.builder(2, Duration.ofSeconds(10)).topics(RlEmailsTopic.class).build();
        private volatile InstantSource engineClock;

        private final class RlEmailsHandler implements RlEmailsTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(4).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                sentAt.add(engineClock.instant());
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "clock-probe";
                }

                @Override
                public void onStart(ExtensionContext context) {
                    engineClock = context.clock();
                }
            })
            .extension(limit)
            .handler(new RlEmailsHandler()));

        @Test
        void startsNoMoreThanTheRateAllows() {
            for (int i = 0; i < 6; i++) {
                ext.varde().push(TaskDraft.of(RlEmailsTopic.class, "e" + i, "x"));
            }

            VardeAdmin.TopicStats stats = ext.tester().drain(RlEmailsTopic.class, Duration.ofSeconds(20));

            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(sentAt).hasSize(6);
            List<Instant> sorted = sentAt.stream().sorted().toList();
            // a burst of 2, then 2 more every 10 s (virtual time)
            assertThat(Duration.between(sorted.get(0), sorted.get(5))).isGreaterThanOrEqualTo(Duration.ofSeconds(19));
        }
    }

    @Nested
    class DatabaseOverridesOnTheEngine {

        private final RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1))
            .topics(RlDbOverrideTopic.class)
            .syncFromDatabase(Duration.ofMillis(50))
            .build();

        private static final class RlDbOverrideHandler implements RlDbOverrideTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
            .extension(limit)
            .handler(new RlDbOverrideHandler()));

        @Test
        void persistsAndSyncsLiveOverridesFromPostgres() {
            VardeAdmin admin = ext.varde().admin();
            String topicName = SpecResolver.topicName(RlDbOverrideTopic.class);
            assertThat(admin.cluster().rateLimits()).isEmpty();
            assertThat(limit.hasOverride(topicName)).isFalse();

            VardeAdmin.RateLimitOverride saved = admin.topic(RlDbOverrideTopic.class).setRateLimit(5, Duration.ofSeconds(2), 3);
            assertThat(saved.topic()).isEqualTo(topicName);
            assertThat(saved.permits()).isEqualTo(5);
            assertThat(saved.per()).isEqualTo(Duration.ofSeconds(2));
            assertThat(saved.burst()).isEqualTo(3);
            assertThat(admin.cluster().rateLimits()).containsExactly(saved);

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);

            assertThat(admin.topic(RlDbOverrideTopic.class).clearRateLimit()).isTrue();
            assertThat(admin.topic(RlDbOverrideTopic.class).clearRateLimit()).isFalse();
            assertThat(admin.cluster().rateLimits()).isEmpty();

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isFalse();
        }

        @Test
        void aMalformedOverrideIsSkippedAndTheOthersStillSync() throws Exception {
            String topicName = SpecResolver.topicName(RlDbOverrideTopic.class);
            ext.varde().admin().topic(RlDbOverrideTopic.class).setRateLimit(5, Duration.ofSeconds(2), 3);
            // Passes the table's checks, but the period does not fit in a long of nanoseconds
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("INSERT INTO varde.topic (name, rate_limit) VALUES ('a-broken-topic', "
                    + "'{\"permits\":1,\"per_ms\":" + Long.MAX_VALUE
                    + ",\"burst\":1,\"revision\":1,\"updated_at\":\"2026-01-01T00:00:00Z\"}'::jsonb)");
            }

            limit.refreshOverrides();

            assertThat(limit.hasOverride("a-broken-topic")).isFalse();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);
        }
    }

    @Nested
    class AcrossNodesOnTheEngine {

        private final List<Instant> ranAt = new CopyOnWriteArrayList<>();
        private final AtomicInteger ranCount = new AtomicInteger();
        private final RateLimit limit = RateLimit.builder(4, Duration.ofSeconds(10))
            .burst(4)
            .topics(RlAcrossTopic.class)
            .acrossNodes()
            .syncFromDatabase(Duration.ofMillis(50))
            .build();
        private volatile InstantSource engineClock;

        private final class RlAcrossHandler implements RlAcrossTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.concurrency(4).batchSize(4).pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
                ranCount.incrementAndGet();
                ranAt.add(engineClock.instant());
                return Decision.success();
            }
        }

        private static final class RlOtherHandler implements RlOtherTopic, TopicHandler<String> {
            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "across-clock-probe";
                }

                @Override
                public void onStart(ExtensionContext context) {
                    engineClock = context.clock();
                }
            })
            .extension(limit)
            .handler(new RlAcrossHandler()));

        @Test
        void activeNodeUsesFullClusterRateEvenWhenOtherNodesDoNotProcessTheTopic() {
            ranAt.clear();
            ranCount.set(0);
            try (Varde otherNode = Varde.builder(ext.dataSource()).nodeName("other-topic-node")
                .migrateSchema(false).handler(new RlOtherHandler()).build()) {
                otherNode.start();

                for (int i = 0; i < 4; i++) {
                    ext.varde().push(TaskDraft.of(RlAcrossTopic.class, "full-" + i, "x"));
                }
                // All 4 burst permits are available to this active node (other node never eats a 1/2 share)
                try (var _ = ext.tester().claimOnly(RlAcrossTopic.class)) {
                    ext.tester().awaitIdle();
                }
                assertThat(ranCount).hasValue(4);
                assertThat(limit.available(SpecResolver.topicName(RlAcrossTopic.class))).isEqualTo(0);
                assertThat(ext.varde().health().extensionDiagnostics().get("rate-limit"))
                    .containsEntry("mode", "cluster-wide (postgres)")
                    .containsEntry(SpecResolver.topicName(RlAcrossTopic.class), "0/4 tokens");
            }
        }

        @Test
        void sharesSingleBurstAndRefillAcrossTwoNodesAndRefundsUnusedPermits() throws Exception {
            String topicName = SpecResolver.topicName(RlAcrossTopic.class);
            RateLimit secondLimit = RateLimit.builder(4, Duration.ofSeconds(10))
                .burst(4)
                .topics(RlAcrossTopic.class)
                .acrossNodes()
                .build();
            AtomicInteger node2Ran = new AtomicInteger();
            final class SecondAcrossHandler implements RlAcrossTopic, TopicHandler<String> {
                @Override
                public void configure(TopicOptions.Builder options) {
                    options.concurrency(2).batchSize(4).pollInterval(Duration.ofMillis(20));
                }

                @Override
                public Decision handle(Task<String> task) {
                    node2Ran.incrementAndGet();
                    return Decision.success();
                }
            }
            try (Varde second = Varde.builder(ext.dataSource())
                .nodeName("second-worker")
                .migrateSchema(false)
                .defaultTopicOptions(opts -> opts.retention(io.github.khopland.varde.Retention.defaults()
                    .withSucceeded(Duration.ofDays(7))))
                .extension(secondLimit)
                .handler(new SecondAcrossHandler())
                .build()) {
                // Only 1 task pushed: second node asks for up to 4 permits, claims 1, and refunds 3
                ext.varde().push(TaskDraft.of(RlAcrossTopic.class, "refund-1", "x"));
                second.start();
                await(() -> node2Ran.get() == 1, "second node handles the single task");
                await(() -> limit.available(topicName) == 3, "unused 3 permits are refunded to Postgres");
                await(() -> secondLimit.available(topicName) == 3, "second node sees the 3 refunded permits");

                // Push 5 more tasks: total burst remaining across the cluster is 3, so at most 3 run immediately
                for (int i = 0; i < 5; i++) {
                    ext.varde().push(TaskDraft.of(RlAcrossTopic.class, "shared-" + i, "x"));
                }
                await(() -> node2Ran.get() == 4, "second node consumes the 3 remaining shared tokens");
                assertThat(limit.available(topicName)).isEqualTo(0);
                // First node is also blocked by the shared empty bucket (no extra 4-token per-node burst)
                ranCount.set(0);
                try (var _ = ext.tester().claimOnly(RlAcrossTopic.class)) {
                    ext.tester().awaitIdle();
                }
                assertThat(ranCount).hasValue(0);
            }
        }

        @Test
        void drainsWithVirtualClockAcrossPostgresBucket() {
            ranAt.clear();
            ranCount.set(0);
            for (int i = 0; i < 8; i++) {
                ext.varde().push(TaskDraft.of(RlAcrossTopic.class, "vclock-" + i, "x"));
            }
            VardeAdmin.TopicStats stats = ext.tester().drain(RlAcrossTopic.class, Duration.ofSeconds(15));
            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(ranCount).hasValue(8);
            List<Instant> sorted = ranAt.stream().sorted().toList();
            // 4 burst immediately, then 4 more over the next 10s of virtual time
            assertThat(Duration.between(sorted.get(0), sorted.get(7))).isGreaterThanOrEqualTo(Duration.ofSeconds(9));
        }

        @Test
        void concurrentDatabaseTakesNeverOverGrantTokens() throws Exception {
            String key = "stress:concurrent-bucket";
            // Seed with capacity 5 and negligible refill (1 per hour)
            int threads = 8;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            AtomicInteger totalGranted = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        go.await();
                        ClaimPermit p = DatabaseRateLimitBuckets.take(
                            ext.dataSource(), key, 5.0, 1.0 / 3600.0, 3, 0L);
                        if (p instanceof ClaimPermit.Allow(int n)) {
                            totalGranted.addAndGet(n);
                        }
                        return null;
                    }));
                }
                ready.await();
                go.countDown();
                for (Future<?> f : futures) {
                    f.get();
                }
            } finally {
                pool.shutdownNow();
            }
            assertThat(totalGranted).hasValue(5);
            assertThat(DatabaseRateLimitBuckets.peek(ext.dataSource(), key, 5.0, 1.0 / 3600.0, 0L)).isEqualTo(0);
        }

        @Test
        void takeStatementUsesPrimaryKeyIndexPlan() throws Exception {
            // Seed enough rows so the planner prefers index lookup over seq scan
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement(DatabaseRateLimitBuckets.SQL_SEED)) {
                for (int i = 0; i < 2_000; i++) {
                    ps.setString(1, "plan-key-" + i);
                    ps.setDouble(2, 10.0);
                    ps.setLong(3, 0L);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            try (Connection conn = ext.dataSource().getConnection()) {
                try (Statement st = conn.createStatement()) {
                    st.execute("ANALYZE varde.rate_limit_bucket");
                    st.execute("SET plan_cache_mode = force_generic_plan");
                }
                try (PreparedStatement ps = conn.prepareStatement(
                    "EXPLAIN (FORMAT TEXT) " + DatabaseRateLimitBuckets.SQL_TAKE)) {
                    ps.setString(1, "plan-key-42");
                    ps.setDouble(2, 10.0);
                    ps.setDouble(3, 1.0);
                    ps.setInt(4, 2);
                    ps.setLong(5, 0L);
                    try (ResultSet rs = ps.executeQuery()) {
                        StringBuilder plan = new StringBuilder();
                        while (rs.next()) {
                            plan.append(rs.getString(1)).append('\n');
                        }
                        assertThat(plan.toString())
                            .contains("rate_limit_bucket_pkey")
                            .doesNotContain("Seq Scan on rate_limit_bucket");
                    }
                } finally {
                    try (Statement st = conn.createStatement()) {
                        st.execute("SET plan_cache_mode = DEFAULT");
                    }
                }
            }
        }

        private static void await(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!condition.getAsBoolean()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting until " + what);
                }
                Thread.sleep(10);
            }
        }
    }

    /** An override set on another node wakes this node's worker that the gate deferred under the old rate. */
    @Nested
    class OverrideFromAnotherNode {

        private final RateLimit limit = RateLimit.builder(1_000, Duration.ofSeconds(1))
            .topics(RlCrossNodeWakeTopic.class)
            .syncFromDatabase(Duration.ofMillis(20))
            .build();
        private final AtomicInteger handled = new AtomicInteger();
        /** Claim attempts, seen by a probe before the rate limit. */
        private final AtomicInteger attempts = new AtomicInteger();
        /** Claim attempts the rate limit let through, seen by a probe after it; the rest it deferred. */
        private final AtomicInteger grants = new AtomicInteger();
        /** Claim attempts not yet settled; one may hold a token it will hand back. */
        private final AtomicInteger inFlight = new AtomicInteger();
        /** How many tasks have run once the deferred one has. */
        private volatile int expectedHandled;

        private final class RlCrossNodeWakeHandler implements RlCrossNodeWakeTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                // Polls rarely, so only a wake-up gets the second task claimed within the test's deadline
                options.pollInterval(Duration.ofMinutes(5));
            }

            @Override
            public Decision handle(Task<String> task) {
                handled.incrementAndGet();
                return Decision.success();
            }
        }

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "defer-probe";
                }

                @Override
                public ClaimGate claimGate(String topic, TopicOptions options) {
                    return new ClaimGate() {
                        @Override
                        public ClaimPermit beforeClaim(int maxTasks) {
                            inFlight.incrementAndGet();
                            attempts.incrementAndGet();
                            return ClaimPermit.allow(maxTasks);
                        }

                        @Override
                        public void afterClaim(int allowed, int claimed) {
                            inFlight.decrementAndGet();
                        }
                    };
                }
            })
            .extension(limit)
            .extension(new TopicExtension() {
                @Override
                public String name() {
                    return "grant-probe";
                }

                @Override
                public ClaimGate claimGate(String topic, TopicOptions options) {
                    return new ClaimGate() {
                        @Override
                        public ClaimPermit beforeClaim(int maxTasks) {
                            grants.incrementAndGet();
                            return ClaimPermit.allow(maxTasks);
                        }

                        @Override
                        public void afterClaim(int allowed, int claimed) {
                        }
                    };
                }
            })
            .handler(new RlCrossNodeWakeHandler()));

        @Test
        void anOverrideSetOnAnotherNodeWakesTheDeferredWorker() throws Exception {
            String topicName = deferTheSecondTask();
            try (Varde adminNode = adminOnlyNode()) {
                adminNode.admin().topic(topicName).setRateLimit(1_000, Duration.ofSeconds(1), 10);
                await(() -> handled.get() == expectedHandled, "the new override wakes the worker on the other node");
                assertThat(adminNode.admin().topic(topicName).clearRateLimit()).isTrue();
            }
        }

        @Test
        void anOverrideClearedOnAnotherNodeWakesTheDeferredWorker() throws Exception {
            String topicName = deferTheSecondTask();
            try (Varde adminNode = adminOnlyNode()) {
                assertThat(adminNode.admin().topic(topicName).clearRateLimit()).isTrue();
                await(() -> handled.get() == expectedHandled, "clearing the override wakes the worker on the other node");
            }
        }

        /** Slows the topic to one task an hour, spends its tokens, and waits until the gate defers the next task. */
        private String deferTheSecondTask() throws InterruptedException {
            String topicName = SpecResolver.topicName(RlCrossNodeWakeTopic.class);
            ext.varde().admin().topic(topicName).setRateLimit(1, Duration.ofHours(1), 1);
            limit.refreshOverrides();
            // Tokens granted under the old rate, or held by an empty claim that hands them back, let tasks through:
            // push until one waits with no claim in flight and the bucket empty, so only new tokens can run it
            for (int pushed = 1; ; pushed++) {
                int handledBefore = handled.get();
                int deferredBefore = deferred();
                ext.varde().push(TaskDraft.of(RlCrossNodeWakeTopic.class, "task-" + pushed, "x"));
                await(() -> handled.get() > handledBefore
                        || (deferred() > deferredBefore && inFlight.get() == 0 && limit.available(topicName) == 0),
                    "the task runs or the rate limit defers it");
                // Ask whether the new task still waits, not whether none is active: the previous task, already
                // handled, stays active until the worker's next claim completes it, and a deferred claim may not
                if (handled.get() == handledBefore && ext.varde().admin().topic(topicName).stats().ready() == 1) {
                    expectedHandled = handledBefore + 1;
                    return topicName;
                }
                // claimed after all: let it finish before the next push
                await(() -> handled.get() > handledBefore, "the claimed task runs");
            }
        }

        private int deferred() {
            int granted = grants.get(); // read first: a grant always follows its attempt
            return attempts.get() - granted;
        }

        /** A node that runs no workers and never registered the topic itself. */
        private Varde adminOnlyNode() {
            Varde node = Varde.builder(ext.dataSource()).nodeName("admin-node").migrateSchema(false)
                .processingEnabled(false).build();
            node.start();
            return node;
        }

        private static void await(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (!condition.getAsBoolean()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting until " + what);
                }
                Thread.sleep(10);
            }
        }
    }

    private static final class RecordingGate implements TopicExtension {
        private final String name;
        private final List<String> log;
        private final int cap;
        boolean deferNext;
        Instant startedAt;

        RecordingGate(String name, List<String> log, int cap) {
            this.name = name;
            this.log = log;
            this.cap = cap;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void onStart(ExtensionContext context) {
            startedAt = context.clock().instant();
            log.add(name + ".start");
        }

        @Override
        public void onClose() {
            log.add(name + ".close");
        }

        @Override
        public ClaimGate claimGate(String topic, TopicOptions options) {
            return new ClaimGate() {
                @Override
                public ClaimPermit beforeClaim(int maxTasks) {
                    log.add(name + ".before(" + maxTasks + ")");
                    if (deferNext) {
                        deferNext = false;
                        return ClaimPermit.defer(Duration.ofSeconds(1));
                    }
                    return ClaimPermit.allow(cap < 0 ? maxTasks : cap);
                }

                @Override
                public void afterClaim(int allowed, int claimed) {
                    log.add(name + ".after(" + allowed + "," + claimed + ")");
                }
            };
        }
    }
}
