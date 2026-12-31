package io.github.khopland.varde.ratelimit;


import io.github.khopland.varde.TopicRef;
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
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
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

    static final TopicRef<String> EMAILS_TOPIC = TopicRef.of("emails", String.class);

    static final TopicRef<String> RL_EMAILS_TOPIC = TopicRef.of("rl-emails", String.class);

    static final TopicRef<String> RL_DB_OVERRIDE_TOPIC = TopicRef.of("rl-db-override", String.class);

    static final TopicRef<String> RL_ACROSS_TOPIC = TopicRef.of("rl-across", String.class);

    static final TopicRef<String> RL_OTHER_TOPIC = TopicRef.of("rl-other", String.class);

    static final TopicRef<String> RL_CROSS_NODE_WAKE_TOPIC = TopicRef.of("rl-cross-node-wake", String.class);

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

    /** With one token each millisecond, waiting for the next one would claim a backlog task by task. */
    @Test
    void waitsForAHandfulOfTokensWhenTheyComeFast() {
        Rate fast = Rate.of(1_000, Duration.ofSeconds(1));
        assertThat(fast.untilWorthwhile(0.0, 10)).isEqualTo(Duration.ofMillis(10));
        assertThat(fast.untilWorthwhile(0.0, 1)).isEqualTo(Duration.ofMillis(1));
        assertThat(fast.untilWorthwhile(0.0, 1_000)).isEqualTo(Duration.ofMillis(50));

        // Never so long that the bucket would overflow
        Rate small = Rate.of(1_000, Duration.ofSeconds(1), 4);
        assertThat(small.untilWorthwhile(0.0, 10)).isEqualTo(Duration.ofMillis(2));
    }

    @Test
    void needsANameWhenShared() {
        RateLimit.Builder shared = RateLimit.builder(1, Duration.ofSeconds(1)).shared();
        assertThatThrownBy(shared::build).isInstanceOf(IllegalStateException.class).hasMessageContaining("name(...)");
        assertThat(RateLimit.builder(1, Duration.ofSeconds(1)).syncFromDatabase().build().name()).isEqualTo("rate-limit");
        assertThat(RateLimit.builder(1, Duration.ofSeconds(1)).name("shared-api").shared().build().name())
            .isEqualTo("shared-api");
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

    @Nested
    class WithHarness {

        @RegisterExtension
        final VardeExtension db = VardeExtension.create().manualProcessing();

        private ExtensionHarness harness(TopicExtension... extensions) {
            return ExtensionHarness.of(extensions).dataSource(db.dataSource());
        }

        @Test
        void grantsUpToTheTokensThenDefersUntilTheNextOneIsDue() {
            RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(10)).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                assertThat(h.claim("emails", 4, 4).claimed()).isEqualTo(4);
                assertThat(h.claim("emails", 50, 50).claimed()).isEqualTo(6);

                ExtensionHarness.Claim empty = h.claim("emails", 10, 10);
                assertThat(empty.deferred()).isTrue();
                assertThat(empty.deferredFor()).isBetween(Duration.ofMillis(500), Duration.ofSeconds(1));

                h.advanceClock(Duration.ofMillis(3_500));
                assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(3);
                // the half token left over counts toward the next one
                assertThat(h.claim("emails", 10, 10).deferredFor())
                    .isBetween(Duration.ofMillis(100), Duration.ofMillis(500));
            }
        }

        @Test
        void exposesDeferralAndGatedTopics() {
            RateLimit rl = RateLimit.builder(1, Duration.ofSeconds(10)).name("rl-test").build();
            try (ExtensionHarness h = harness(rl).topic("emails").start()) {
                assertThat(h.claim("emails", 1, 1).claimed()).isEqualTo(1);
                assertThat(rl.deferredCount()).isZero();
                assertThat(h.claim("emails", 1, 1).deferred()).isTrue();
                assertThat(rl.deferredCount()).isEqualTo(1L);
                assertThat(rl.gatedTopics()).contains("emails");
            }
        }

        @Test
        void updateChangesTheRateAtTheNextClaimAndWakesTheTopics() {
            RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(10)).build();
            try (ExtensionHarness h = harness(limit).topic("emails").topic("sms").start()) {
                assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(10);
                h.claim("sms", 1, 1);
                h.clearWoken();
                h.advanceClock(Duration.ofSeconds(5));

                limit.update(100, Duration.ofSeconds(10));

                assertThat(h.woken()).containsExactlyInAnyOrder("emails", "sms");
                assertThat(limit.permits()).isEqualTo(100);
                assertThat(limit.burst()).isEqualTo(100);  // no explicit burst: it follows permits
                assertThat(h.diagnostics().get("rate-limit")).containsEntry("rate", "100 per 10s, burst 100");
                // the 5 seconds before the change earned tokens at the old rate
                assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(5);
                h.advanceClock(Duration.ofSeconds(1));
                assertThat(h.claim("emails", 100, 100).claimed()).isEqualTo(10);
            }
        }

        @Test
        void updateKeepsAnExplicitBurstAndALowerBurstCutsTheBucket() {
            RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(1)).burst(8).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                assertThat(limit.available("emails")).isEqualTo(8);

                limit.update(20, Duration.ofMinutes(1));
                assertThat(limit.burst()).isEqualTo(8);
                assertThat(h.diagnostics().get("rate-limit")).containsEntry("rate", "20 per 1m, burst 8");

                limit.update(20, Duration.ofMinutes(1), 3);
                assertThat(limit.available("emails")).isEqualTo(3);
                assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(3);
                assertThat(h.claim("emails", 10, 10).deferredFor())
                    .isBetween(Duration.ofSeconds(2), Duration.ofSeconds(3));  // 20 a minute
            }
        }

        @Test
        void refundsTokensTheClaimDidNotUse() {
            RateLimit limit = RateLimit.builder(10, Duration.ofMinutes(1)).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                ExtensionHarness.Claim claim = h.claim("emails", 8, 3);

                assertThat(claim.allowed()).isEqualTo(8);
                assertThat(claim.claimed()).isEqualTo(3);
                assertThat(limit.available("emails")).isEqualTo(7);
                assertThat(h.diagnostics().get("rate-limit")).containsEntry("emails", "~7/10 tokens");
            }
        }

        @Test
        void diagnosticsDoesNotAcquireDatabaseConnectionsAndReportsOutagesHonestly() {
            AtomicInteger connections = new AtomicInteger();
            java.util.concurrent.atomic.AtomicBoolean failDb = new java.util.concurrent.atomic.AtomicBoolean();
            javax.sql.DataSource counting = (javax.sql.DataSource) java.lang.reflect.Proxy.newProxyInstance(
                javax.sql.DataSource.class.getClassLoader(),
                new Class<?>[]{javax.sql.DataSource.class},
                (_, method, args) -> {
                    if ("getConnection".equals(method.getName())) {
                        connections.incrementAndGet();
                        if (failDb.get()) {
                            throw new java.sql.SQLException("simulated outage");
                        }
                    }
                    return method.invoke(db.dataSource(), args);
                });
            RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(10)).build();
            try (ExtensionHarness h = ExtensionHarness.of(limit).dataSource(counting).topic("emails").start()) {
                assertThat(h.claim("emails", 8, 3).claimed()).isEqualTo(3);
                int before = connections.get();
                assertThat(before).isPositive();

                assertThat(h.diagnostics().get("rate-limit")).containsEntry("emails", "~7/10 tokens");
                h.advanceClock(Duration.ofSeconds(2));
                assertThat(h.diagnostics().get("rate-limit")).containsEntry("emails", "~9/10 tokens");
                assertThat(connections).as("diagnostics must stay zero-SQL").hasValue(before);

                // During a database outage, diagnostics must not project a stale snapshot up to full tokens
                failDb.set(true);
                assertThat(h.claim("emails", 1, 1).deferred()).isTrue();
                int afterOutageClaim = connections.get();
                h.advanceClock(Duration.ofMinutes(1));
                assertThat(h.diagnostics().get("rate-limit")).containsEntry("emails", "unknown (database unreachable)");
                assertThat(connections).as("outage diagnostics must still stay zero-SQL").hasValue(afterOutageClaim);
            }
        }

        @Test
        void burstCapsTheBucketAndRefillNeverExceedsIt() {
            RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)).burst(5).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                assertThat(h.claim("emails", 50, 50).claimed()).isEqualTo(5);
                h.advanceClock(Duration.ofHours(1));
                assertThat(limit.available("emails")).isEqualTo(5);
            }
        }

        @Test
        void topicsHaveTheirOwnBucketUnlessShared() {
            RateLimit own = RateLimit.builder(3, Duration.ofMinutes(1)).build();
            try (ExtensionHarness h = harness(own).topic("a").topic("b").start()) {
                assertThat(h.claim("a", 10, 10).claimed()).isEqualTo(3);
                assertThat(h.claim("b", 10, 10).claimed()).isEqualTo(3);
            }

            RateLimit shared = RateLimit.builder(3, Duration.ofMinutes(1)).name("shared-limit").shared().build();
            try (ExtensionHarness h = harness(shared).topic("a").topic("b").start()) {
                assertThat(h.claim("a", 2, 2).claimed()).isEqualTo(2);
                assertThat(h.claim("b", 10, 10).claimed()).isEqualTo(1);
                assertThat(h.claim("a", 10, 10).deferred()).isTrue();
                assertThat(h.diagnostics().get("shared-limit")).containsOnlyKeys("rate", "shared");
            }
        }

        @Test
        void refundedTokensWakeTheTopicsThatWereDeferredMeanwhile() {
            RateLimit limit = RateLimit.builder(10, Duration.ofHours(1)).name("shared-wake").shared().build();
            TopicOptions options = TopicOptions.builder().build();
            try (ExtensionHarness h = harness(limit).topic("a").topic("b").start()) {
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
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                assertThat(limit.available("no-such-topic")).isEqualTo(4);
                assertThat(h.diagnostics().get("rate-limit")).containsOnlyKeys("rate");
            }
        }

        @Test
        void topicsLimitsWhereItApplies() {
            RateLimit limit = RateLimit.builder(1, Duration.ofMinutes(1)).topics(EMAILS_TOPIC).build();
            try (ExtensionHarness h = harness(limit).topic("emails").topic("sms").start()) {
                assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(1);
                assertThat(h.claim("sms", 10, 10).claimed()).isEqualTo(10);
            }
        }

        @Test
        void availableAndHasOverrideTakeTheTopicClass() {
            RateLimit limit = RateLimit.builder(10, Duration.ofMinutes(1)).burst(4).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                h.claim("emails", 3, 3);
                assertThat(limit.available(EMAILS_TOPIC)).isEqualTo(limit.available("emails")).isEqualTo(1);
                assertThat(limit.hasOverride(EMAILS_TOPIC)).isFalse();
            }
        }

        @Test
        void goesOnWhenTheClockIsSetBack() {
            RateLimit limit = RateLimit.builder(10, Duration.ofSeconds(10)).build();
            try (ExtensionHarness h = harness(limit).topic("emails").start()) {
                assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(10);
                assertThat(h.claim("emails", 10, 10).deferred()).isTrue();
                h.at(h.now().minus(Duration.ofHours(1)));
                // The local emptyUntil cache must not keep the worker waiting for an hour
                assertThat(h.claim("emails", 10, 10).deferredFor()).isLessThanOrEqualTo(PostgresBuckets.RECHECK);
                h.advanceClock(Duration.ofHours(1).plusSeconds(10));
                assertThat(h.claim("emails", 10, 10).claimed()).isEqualTo(10);
            }
        }

        /** The harness follows the engine's gate contract: narrowing, first defer wins, reverse unwind. */
        @Test
        void harnessRunsGatesInOrderNarrowsAndUnwindsInReverse() {
            List<String> log = new ArrayList<>();
            RateLimit first = RateLimit.builder(4, Duration.ofMinutes(1)).name("first").build();
            RecordingGate second = new RecordingGate("second", log, 2);
            RecordingGate third = new RecordingGate("third", log, -1);

            try (ExtensionHarness h = harness(first, second, third).topic("t").start()) {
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
        private final RateLimit limit = RateLimit.builder(2, Duration.ofSeconds(10)).topics(RL_EMAILS_TOPIC).build();
        private volatile InstantSource engineClock;

        private final class RlEmailsHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_EMAILS_TOPIC; }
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
                ext.varde().push(TaskDraft.of(RL_EMAILS_TOPIC, "e" + i, "x"));
            }

            VardeAdmin.TopicStats stats = ext.tester().drain(RL_EMAILS_TOPIC, Duration.ofSeconds(20));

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
            .topics(RL_DB_OVERRIDE_TOPIC)
            .syncFromDatabase(Duration.ofMillis(50))
            .build();

        private static final class RlDbOverrideHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_DB_OVERRIDE_TOPIC; }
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
            RateLimitAdmin admin = RateLimitAdmin.of(ext.varde());
            String topicName = RL_DB_OVERRIDE_TOPIC.name();
            assertThat(admin.list()).isEmpty();
            assertThat(limit.hasOverride(topicName)).isFalse();

            RateLimitOverride saved = admin.set(topicName, 5, Duration.ofSeconds(2), 3);
            assertThat(saved.topic()).isEqualTo(topicName);
            assertThat(saved.permits()).isEqualTo(5);
            assertThat(saved.per()).isEqualTo(Duration.ofSeconds(2));
            assertThat(saved.burst()).isEqualTo(3);
            assertThat(admin.list()).containsExactly(saved);

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);

            assertThat(admin.clear(topicName)).isTrue();
            assertThat(admin.clear(topicName)).isFalse();
            assertThat(admin.list()).isEmpty();

            limit.refreshOverrides();
            assertThat(limit.hasOverride(topicName)).isFalse();
        }

        @Test
        void aMalformedOverrideIsSkippedAndTheOthersStillSync() throws Exception {
            String topicName = RL_DB_OVERRIDE_TOPIC.name();
            RateLimitAdmin.of(ext.varde()).set(topicName, 5, Duration.ofSeconds(2), 3);
            // Passes the table's checks, but the period does not fit in a long of nanoseconds
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("INSERT INTO varde.rate_limit_override (topic_name, permits, per_ms, burst, revision) "
                    + "VALUES ('a-broken-topic', 1, " + Long.MAX_VALUE + ", 1, 1)");
            }

            limit.refreshOverrides();

            assertThat(limit.hasOverride("a-broken-topic")).isFalse();
            assertThat(limit.hasOverride(topicName)).isTrue();
            assertThat(limit.available(topicName)).isEqualTo(3);
        }
    }

    /** A limit in the database belongs to a topic, so a shared limit has one of its own. */
    @Nested
    class SharedOverrideOnTheEngine {

        private final RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)).name("partner-api").shared()
            .syncFromDatabase().build();

        @RegisterExtension
        final VardeExtension ext = VardeExtension.create().configure(b -> b
            .extension(limit)
            .topic(RL_OTHER_TOPIC, _ -> Decision.success()));

        @Test
        void isSetByTheNameOfTheLimit() {
            RateLimitAdmin.of(ext.varde()).set("partner-api", 5, Duration.ofSeconds(2), 3);
            limit.refreshOverrides();
            assertThat(limit.hasOverride(RL_OTHER_TOPIC)).isTrue();
            ext.varde().push(TaskDraft.of(RL_OTHER_TOPIC, "makes-the-bucket", "x"));
            ext.tester().awaitIdle();
            assertThat(limit.diagnostics().get("shared")).endsWith("/3 tokens (override: 5 per 2s, burst 3)");

            assertThat(RateLimitAdmin.of(ext.varde()).clear("partner-api")).isTrue();
            limit.refreshOverrides();
            assertThat(limit.hasOverride(RL_OTHER_TOPIC)).isFalse();
        }
    }


    @Nested
    class AcrossNodesOnTheEngine {

        private final List<Instant> ranAt = new CopyOnWriteArrayList<>();
        private final AtomicInteger ranCount = new AtomicInteger();
        private final RateLimit limit = RateLimit.builder(4, Duration.ofSeconds(10))
            .burst(4)
            .topics(RL_ACROSS_TOPIC)
            .name("rl-across")
            .syncFromDatabase(Duration.ofMillis(50))
            .build();
        private volatile InstantSource engineClock;
        private volatile ExtensionContext context;

        /** The buckets as another node with the same name for its limit has them. */
        private PostgresBuckets node(String name, Rate rate) {
            return new PostgresBuckets(name, context, _ -> rate);
        }

        private final class RlAcrossHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_ACROSS_TOPIC; }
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

        private static final class RlOtherHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_OTHER_TOPIC; }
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
                    AcrossNodesOnTheEngine.this.context = context;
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
                    ext.varde().push(TaskDraft.of(RL_ACROSS_TOPIC, "full-" + i, "x"));
                }
                // All 4 burst permits are available to this active node (other node never eats a 1/2 share)
                try (var _ = ext.tester().claimOnly(RL_ACROSS_TOPIC)) {
                    ext.tester().awaitIdle();
                }
                assertThat(ranCount).hasValue(4);
                assertThat(limit.available(RL_ACROSS_TOPIC.name())).isEqualTo(0);
                assertThat(ext.varde().health().extensionDiagnostics().get("rl-across"))
                    .containsEntry(RL_ACROSS_TOPIC.name(), "~0/4 tokens");
            }
        }

        @Test
        void sharesSingleBurstAndRefillAcrossTwoNodesAndRefundsUnusedPermits() throws Exception {
            String topicName = RL_ACROSS_TOPIC.name();
            RateLimit secondLimit = RateLimit.builder(4, Duration.ofSeconds(10))
                .burst(4)
                .topics(RL_ACROSS_TOPIC)
                .name("rl-across")
                .build();
            AtomicInteger node2Ran = new AtomicInteger();
            final class SecondAcrossHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_ACROSS_TOPIC; }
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
                ext.varde().push(TaskDraft.of(RL_ACROSS_TOPIC, "refund-1", "x"));
                second.start();
                await(() -> node2Ran.get() == 1, "second node handles the single task");
                await(() -> limit.available(topicName) == 3, "unused 3 permits are refunded to Postgres");
                await(() -> secondLimit.available(topicName) == 3, "second node sees the 3 refunded permits");

                // Push 5 more tasks: total burst remaining across the cluster is 3, so at most 3 run immediately
                for (int i = 0; i < 5; i++) {
                    ext.varde().push(TaskDraft.of(RL_ACROSS_TOPIC, "shared-" + i, "x"));
                }
                await(() -> node2Ran.get() == 4, "second node consumes the 3 remaining shared tokens");
                assertThat(limit.available(topicName)).isEqualTo(0);
                // First node is also blocked by the shared empty bucket (no extra 4-token per-node burst)
                ranCount.set(0);
                try (var _ = ext.tester().claimOnly(RL_ACROSS_TOPIC)) {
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
                ext.varde().push(TaskDraft.of(RL_ACROSS_TOPIC, "vclock-" + i, "x"));
            }
            VardeAdmin.TopicStats stats = ext.tester().drain(RL_ACROSS_TOPIC, Duration.ofSeconds(15));
            assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
            assertThat(ranCount).hasValue(8);
            List<Instant> sorted = ranAt.stream().sorted().toList();
            // 4 burst immediately, then 4 more over the next 10s of virtual time
            assertThat(Duration.between(sorted.get(0), sorted.get(7))).isGreaterThanOrEqualTo(Duration.ofSeconds(9));
        }

        /** Its workers would otherwise ask Postgres one after the other, and hear the same. */
        @Test
        void aNodeAsksOnceWhetherABucketIsEmpty() throws Exception {
            Rate rate = Rate.of(1, Duration.ofSeconds(4), 5);
            PostgresBuckets here = node("once", rate);
            PostgresBuckets elsewhere = node("once", rate);
            assertThat(here.take("bucket", "a", 5)).isEqualTo(ClaimPermit.allow(5));
            assertThat(here.take("bucket", "a", 5)).isInstanceOf(ClaimPermit.Defer.class);

            setTokens("once:bucket", 5);
            assertThat(here.take("bucket", "b", 5)).as("still knows what it was told").isInstanceOf(ClaimPermit.Defer.class);
            assertThat(elsewhere.take("bucket", "a", 2)).isEqualTo(ClaimPermit.allow(2));

            // Unless it puts tokens back itself, and then it wakes whoever waits for them
            assertThat(here.refund("bucket", "a", 1, false)).containsExactlyInAnyOrder("a", "b");
            assertThat(here.take("bucket", "b", 5)).isEqualTo(ClaimPermit.allow(4));
        }

        /** Another node may put tokens back long before the next one is due, and does not tell. */
        @Test
        void aWorkerLooksAgainAfterAWhileHoweverSlowTheRate() {
            PostgresBuckets here = node("slow", Rate.of(1, Duration.ofDays(1)));
            assertThat(here.take("bucket", "a", 1)).isEqualTo(ClaimPermit.allow(1));
            assertThat(here.take("bucket", "a", 1)).isEqualTo(ClaimPermit.defer(PostgresBuckets.RECHECK));
        }

        @Test
        void tokensEarnedBeforeTheRateChangesCountAtTheOldRate() throws Exception {
            AtomicReference<Rate> rate = new AtomicReference<>(Rate.of(1, Duration.ofHours(1), 100));
            PostgresBuckets buckets = new PostgresBuckets("changing", context, _ -> rate.get());
            assertThat(buckets.take("bucket", "a", 100)).isEqualTo(ClaimPermit.allow(100));
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("UPDATE varde.rate_limit_bucket SET refilled_at = refilled_at - interval '2 hours' WHERE bucket_key = 'changing:bucket'");
            }
            buckets.fill();
            rate.set(Rate.of(1, Duration.ofMinutes(1), 100));
            assertThat(buckets.available("bucket")).isEqualTo(2);
        }

        @Test
        void anErrorHoldsTheTopicBack() throws Exception {
            PostgresBuckets here = node("broken", Rate.of(10, Duration.ofSeconds(1)));
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE varde.rate_limit_bucket RENAME TO away");
                try {
                    assertThat(here.take("bucket", "a", 1)).isEqualTo(ClaimPermit.defer(Duration.ofSeconds(1)));
                    assertThat(here.available("bucket")).isZero();
                } finally {
                    st.execute("ALTER TABLE varde.away RENAME TO rate_limit_bucket");
                }
            }
            assertThat(here.available("bucket")).isEqualTo(10);
        }

        /** A name may have colons, which are also what comes before the topic in the key of a bucket. */
        @Test
        void aDeletedTopicTakesOnlyItsOwnBuckets() throws Exception {
            RateLimit first = RateLimit.builder(1, Duration.ofDays(1)).name("first").build();
            for (String topic : List.of("mail", "eu:mail")) {
                ext.varde().push(TaskDraft.of(TopicRef.of(topic, String.class), "k", "x"));
                for (String limit : List.of("first", "second")) {
                    assertThat(node(limit, Rate.of(1, Duration.ofDays(1))).take(topic, topic, 1)).isEqualTo(ClaimPermit.allow(1));
                }
            }
            try (Connection conn = ext.dataSource().getConnection()) {
                first.onTopicDeleted(conn, "mail");
            }
            Rate rate = Rate.of(1, Duration.ofDays(1));
            assertThat(List.of(node("first", rate).available("mail"), node("second", rate).available("mail"))).containsExactly(1, 1);
            assertThat(List.of(node("first", rate).available("eu:mail"), node("second", rate).available("eu:mail"))).containsExactly(0, 0);
        }

        private void setTokens(String key, int tokens) throws Exception {
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement("UPDATE varde.rate_limit_bucket SET tokens = ? WHERE bucket_key = ?")) {
                ps.setInt(1, tokens);
                ps.setString(2, key);
                assertThat(ps.executeUpdate()).isEqualTo(1);
            }
        }

        @Test
        void concurrentDatabaseTakesNeverOverGrantTokens() throws Exception {
            // One for each node: 5 tokens and negligible refill (1 per hour)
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
                        ClaimPermit p = node("stress", Rate.of(1, Duration.ofHours(1), 5)).take("bucket", "topic", 3);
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
            assertThat(node("stress", Rate.of(1, Duration.ofHours(1), 5)).available("bucket")).isZero();
        }

        @Test
        void takeStatementUsesPrimaryKeyIndexPlan() throws Exception {
            // Seed enough rows so the planner prefers index lookup over seq scan
            try (Connection conn = ext.dataSource().getConnection();
                 PreparedStatement ps = conn.prepareStatement(PostgresBuckets.SEED)) {
                for (int i = 0; i < 2_000; i++) {
                    ps.setString(1, "plan-key-" + i);
                    ps.setDouble(2, 10.0);
                    ps.setDouble(3, 1.0);
                    ps.setLong(4, 0L);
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
                    "EXPLAIN (FORMAT TEXT) " + PostgresBuckets.TAKE)) {
                    ps.setString(1, "plan-key-42");
                    ps.setDouble(2, 10.0);
                    ps.setDouble(3, 1.0);
                    ps.setLong(4, 0L);
                    ps.setInt(5, 2);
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
            .topics(RL_CROSS_NODE_WAKE_TOPIC)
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

        private final class RlCrossNodeWakeHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return RL_CROSS_NODE_WAKE_TOPIC; }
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
                RateLimitAdmin.of(adminNode).set(topicName, 1_000, Duration.ofSeconds(1), 10);
                await(() -> handled.get() == expectedHandled, "the new override wakes the worker on the other node");
                assertThat(RateLimitAdmin.of(adminNode).clear(topicName)).isTrue();
            }
        }

        @Test
        void anOverrideClearedOnAnotherNodeWakesTheDeferredWorker() throws Exception {
            String topicName = deferTheSecondTask();
            try (Varde adminNode = adminOnlyNode()) {
                assertThat(RateLimitAdmin.of(adminNode).clear(topicName)).isTrue();
                await(() -> handled.get() == expectedHandled, "clearing the override wakes the worker on the other node");
            }
        }

        /** Slows the topic to one task an hour, spends its tokens, and waits until the gate defers the next task. */
        private String deferTheSecondTask() throws InterruptedException {
            String topicName = RL_CROSS_NODE_WAKE_TOPIC.name();
            RateLimitAdmin.of(ext.varde()).set(topicName, 1, Duration.ofHours(1), 1);
            limit.refreshOverrides();
            // Tokens granted under the old rate, or held by an empty claim that hands them back, let tasks through:
            // push until one waits with no claim in flight and the bucket empty, so only new tokens can run it
            for (int pushed = 1; ; pushed++) {
                int handledBefore = handled.get();
                int deferredBefore = deferred();
                ext.varde().push(TaskDraft.of(RL_CROSS_NODE_WAKE_TOPIC, "task-" + pushed, "x"));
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
                .producerOnly().build();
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
