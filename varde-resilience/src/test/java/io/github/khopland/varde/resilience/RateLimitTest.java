package io.github.khopland.varde.resilience;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.SpecResolver;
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
    void acrossNodesSplitsTheRateAndBurstOverTheLiveNodes() {
        RateLimit limit = RateLimit.builder(12, Duration.ofSeconds(1)).acrossNodes(Duration.ofSeconds(5)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").liveNodes(3).start()) {
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(4);  // 12 / 3
            assertThat(limit.liveNodes()).isEqualTo(3);
            assertThat(h.diagnostics().get("rate-limit"))
                .containsEntry("nodes", "3 live; this node takes 1/3 of the rate")
                .containsEntry("emails", "0/4 tokens");

            h.advanceClock(Duration.ofSeconds(1));
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(4);  // refills at 4 a second

            // a node stops; this node notices at the next count, 5 s after the last
            h.liveNodes(2);
            h.advanceClock(Duration.ofSeconds(1));
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(4);
            h.advanceClock(Duration.ofSeconds(3));
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(6);  // 12 / 2
            assertThat(limit.liveNodes()).isEqualTo(2);

            // nodes join: the share shrinks, and what is already in the bucket is cut to it
            h.liveNodes(6);
            h.advanceClock(Duration.ofSeconds(5));
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(2);  // 12 / 6
        }
    }

    @Test
    void withoutAcrossNodesEachNodeGetsTheWholeRate() {
        RateLimit limit = RateLimit.builder(12, Duration.ofSeconds(1)).build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").liveNodes(3).start()) {
            assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(12);
            assertThat(limit.liveNodes()).isEqualTo(1);
            assertThat(h.diagnostics().get("rate-limit")).doesNotContainKey("nodes");
        }
    }

    @Test
    void aShareNeverDropsBelowOneTask() {
        RateLimit limit = RateLimit.builder(1, Duration.ofSeconds(1)).acrossNodes().build();
        try (ExtensionHarness h = ExtensionHarness.of(limit).topic("emails").liveNodes(4).start()) {
            assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(1);
            ExtensionHarness.Claim next = h.claim("emails", 10, 10);
            // a quarter of a task a second: the next one is due in 4 s
            assertThat(next.deferredFor()).isEqualTo(Duration.ofSeconds(4));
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

    /** With a slow count, taking the interval from before the query would leave the next one already due. */
    @Test
    void theNextNodeCountIsDueAnIntervalAfterTheLastOneFinished() {
        RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).acrossNodes(Duration.ofSeconds(5)).build();
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2030-01-01T00:00:00Z"));
        AtomicInteger counts = new AtomicInteger();
        VardeAdmin admin = (VardeAdmin) Proxy.newProxyInstance(VardeAdmin.class.getClassLoader(),
            new Class<?>[] {VardeAdmin.class}, (proxy, method, args) -> {
                assertThat(method.getName()).isEqualTo("nodes");
                counts.incrementAndGet();
                now.updateAndGet(t -> t.plusSeconds(8));  // slower than the interval
                return List.of();
            });
        limit.onStart(new StubContext(now::get, admin));
        ClaimGate gate = Objects.requireNonNull(limit.claimGate("emails", TopicOptions.builder().build()));

        for (int i = 0; i < 5; i++) {
            gate.beforeClaim(1);
        }
        assertThat(counts).hasValue(1);
        now.updateAndGet(t -> t.plusSeconds(5));
        gate.beforeClaim(1);
        assertThat(counts).hasValue(2);
    }

    private record StubContext(InstantSource clock, VardeAdmin admin) implements ExtensionContext {
        @Override
        public DataSource dataSource() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long nodeId() {
            return 1;
        }

        @Override
        public Duration clockOffset() {
            return Duration.ZERO;
        }

        @Override
        public boolean migrateSchema() {
            return false;
        }

        @Override
        public Map<String, TopicOptions> workerTopics() {
            return Map.of();
        }

        @Override
        public void wakeTopic(String topic) {}

        @Override
        public void announceReady(String topic) {}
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
    void rejectsBadSettings() {
        assertThatThrownBy(() -> RateLimit.builder(1, Duration.ofSeconds(1)).acrossNodes(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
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

            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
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
            assertThat(admin.rateLimits()).isEmpty();
            assertThat(limit.hasOverride(topicName)).isFalse();

            VardeAdmin.RateLimitOverride saved = admin.setRateLimit(RlDbOverrideTopic.class, 5, Duration.ofSeconds(2), 3);
            assertThat(saved.topic()).isEqualTo(topicName);
            assertThat(saved.permits()).isEqualTo(5);
            assertThat(saved.per()).isEqualTo(Duration.ofSeconds(2));
            assertThat(saved.burst()).isEqualTo(3);
            assertThat(admin.rateLimits()).containsExactly(saved);

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);

            assertThat(admin.clearRateLimit(RlDbOverrideTopic.class)).isTrue();
            assertThat(admin.clearRateLimit(RlDbOverrideTopic.class)).isFalse();
            assertThat(admin.rateLimits()).isEmpty();

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isFalse();
        }

        @Test
        void aMalformedOverrideIsSkippedAndTheOthersStillSync() throws Exception {
            String topicName = SpecResolver.topicName(RlDbOverrideTopic.class);
            ext.varde().admin().setRateLimit(RlDbOverrideTopic.class, 5, Duration.ofSeconds(2), 3);
            // Passes the table's checks, but the period does not fit in a long of nanoseconds
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("INSERT INTO varde.topic_rate_limit (topic_name, permits, per_ms, burst) "
                    + "VALUES ('a-broken-topic', 1, " + Long.MAX_VALUE + ", 1)");
            }

            limit.refreshOverrides();

            assertThat(limit.hasOverride("a-broken-topic")).isFalse();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);
        }
    }

    @Nested
    class AcrossNodesOnTheEngine {

        private final RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)).topics(RlAcrossTopic.class)
            .acrossNodes(Duration.ofMillis(50)).build();

        private static final class RlAcrossHandler implements RlAcrossTopic, TopicHandler<String> {
            @Override
            public void configure(TopicOptions.Builder options) {
                options.pollInterval(Duration.ofMillis(20));
            }

            @Override
            public Decision handle(Task<String> task) {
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
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(limit)
            .handler(new RlAcrossHandler()));

        @Test
        void countsTheProcessingNodesRegisteredInPostgres() throws Exception {
            awaitLiveNodes(1);

            // a push-only node does not register, so it does not take a share
            try (Varde pushOnly = Varde.builder(ext.dataSource()).migrateSchema(false)
                .processingEnabled(false).build()) {
                pushOnly.start();
                Varde second = Varde.builder(ext.dataSource()).nodeName("second").migrateSchema(false)
                    .handler(new RlOtherHandler()).build();
                second.start();
                try {
                    awaitLiveNodes(2);
                    assertThat(ext.varde().health().extensionDiagnostics().get("rate-limit"))
                        .containsEntry("nodes", "2 live; this node takes 1/2 of the rate");
                } finally {
                    second.close();
                }
                awaitLiveNodes(1);
            }
        }

        private void awaitLiveNodes(int expected) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (limit.liveNodes() != expected && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(limit.liveNodes()).isEqualTo(expected);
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
                adminNode.admin().setRateLimit(topicName, 1_000, Duration.ofSeconds(1), 10);
                await(() -> handled.get() == expectedHandled, "the new override wakes the worker on the other node");
                assertThat(adminNode.admin().clearRateLimit(topicName)).isTrue();
            }
        }

        @Test
        void anOverrideClearedOnAnotherNodeWakesTheDeferredWorker() throws Exception {
            String topicName = deferTheSecondTask();
            try (Varde adminNode = adminOnlyNode()) {
                assertThat(adminNode.admin().clearRateLimit(topicName)).isTrue();
                await(() -> handled.get() == expectedHandled, "clearing the override wakes the worker on the other node");
            }
        }

        /** Slows the topic to one task an hour, spends its tokens, and waits until the gate defers the next task. */
        private String deferTheSecondTask() throws InterruptedException {
            String topicName = SpecResolver.topicName(RlCrossNodeWakeTopic.class);
            ext.varde().admin().setRateLimit(topicName, 1, Duration.ofHours(1), 1);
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
                if (handled.get() == handledBefore && ext.varde().admin().stats(topicName).active() == 0) {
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
