package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedHealthIndicatorTest {

    @VardeName("health-target")
    private interface Target extends TopicSpec<String> {}

    @VardeName("flaky")
    private static final class FlakyFeed implements FeedHandler<String> {
        private final AtomicBoolean broken;

        FlakyFeed(AtomicBoolean broken) {
            this.broken = broken;
        }

        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<String, Long> read(String partition, Long cursor, int max) {
                    if (broken.get()) {
                        throw new IllegalStateException("upstream schema changed");
                    }
                    return Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    @VardeName("degraded-feed")
    private static final class DegradedFeed implements FeedHandler<String> {
        private final AtomicBoolean broken;

        DegradedFeed(AtomicBoolean broken) {
            this.broken = broken;
        }

        @Override
        public FeedSource source() {
            return new FlakyFeed(broken).source();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.healthOnError(FeedHealthAction.DEGRADED)
                .healthGracePeriod(Duration.ofMinutes(5));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    @VardeName("ignored-feed")
    private static final class IgnoredFeed implements FeedHandler<String> {
        private final AtomicBoolean broken;

        IgnoredFeed(AtomicBoolean broken) {
            this.broken = broken;
        }

        @Override
        public FeedSource source() {
            return new FlakyFeed(broken).source();
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.healthOnError(FeedHealthAction.IGNORE);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    @VardeName("degraded-on-pause")
    private static final class DegradedOnPauseFeed implements FeedHandler<String> {
        @Override
        public void configure(FeedOptions.Builder options) {
            options.healthOnPause(FeedHealthAction.DEGRADED)
                .pauseGracePeriod(Duration.ofMinutes(5));
        }

        @Override
        public FeedSource source() {
            return emptyCursorSource(List.of("default"));
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    @VardeName("down-on-pause")
    private static final class DownOnPauseFeed implements FeedHandler<String> {
        @Override
        public void configure(FeedOptions.Builder options) {
            options.healthOnPause(FeedHealthAction.DOWN);
        }

        @Override
        public FeedSource source() {
            // Zero discovered partitions: whole-feed pause must still surface as DOWN.
            return emptyCursorSource(List.of());
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    private static CursorSource<String, Long> emptyCursorSource(List<String> partitions) {
        return new CursorSource<String, Long>() {
            @Override
            public List<String> partitions() {
                return partitions;
            }

            @Override
            public CursorCodec<Long> cursors() {
                return CursorCodec.number();
            }

            @Override
            public Long beginning(String partition) {
                return 0L;
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) {
                return Page.empty(cursor);
            }
        };
    }

    private final AtomicBoolean flakyBroken = new AtomicBoolean();
    private final AtomicBoolean degradedBroken = new AtomicBoolean();
    private final AtomicBoolean ignoredBroken = new AtomicBoolean();
    private final VardeFeeds feeds = VardeFeeds.of(
        new FlakyFeed(flakyBroken),
        new DegradedFeed(degradedBroken),
        new IgnoredFeed(ignoredBroken),
        new DegradedOnPauseFeed(),
        new DownOnPauseFeed()
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds));

    @Test
    void reportsDownWithTheErrorWhileAPartitionIsFailing() {
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds);
        Health healthy = indicator.health();
        assertThat(healthy.getStatus()).isEqualTo(Status.UP);
        assertThat(healthy.getDetails()).containsEntry("degraded", false);

        flakyBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.flaky")) {
            ext.tester().awaitIdle();
        }
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("degraded", false);
        @SuppressWarnings("unchecked")
        Map<String, Object> flaky = (Map<String, Object>) ((Map<String, Object>) health.getDetails().get("feeds")).get("flaky");
        assertThat(flaky.get("failing").toString()).contains("upstream schema changed");
    }

    @Test
    void honorsIgnoreDegradedAndHealthGracePeriod() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds, now::get);

        // IGNORE keeps overall status UP even while failing, while keeping failure details visible
        ignoredBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.ignored-feed")) {
            ext.tester().awaitIdle();
        }
        Health ignoredHealth = indicator.health();
        assertThat(ignoredHealth.getStatus()).isEqualTo(Status.UP);
        assertThat(ignoredHealth.getDetails()).containsEntry("degraded", false);
        @SuppressWarnings("unchecked")
        Map<String, Object> ignoredDetails =
            (Map<String, Object>) ((Map<String, Object>) ignoredHealth.getDetails().get("feeds")).get("ignored-feed");
        assertThat(ignoredDetails.get("failing").toString()).contains("upstream schema changed");

        // DEGRADED with 5m grace period stays UP (degraded=false) within the grace window,
        // then stays UP with degraded=true once past the grace period
        degradedBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.degraded-feed")) {
            ext.tester().awaitIdle();
        }
        now.set(Instant.now());
        Health withinGrace = indicator.health();
        assertThat(withinGrace.getStatus()).isEqualTo(Status.UP);
        assertThat(withinGrace.getDetails()).containsEntry("degraded", false);

        now.set(Instant.now().plus(Duration.ofMinutes(6)));
        Health degradedHealth = indicator.health();
        assertThat(degradedHealth.getStatus()).isEqualTo(Status.UP);
        assertThat(degradedHealth.getDetails()).containsEntry("degraded", true);

        // DOWN outranks DEGRADED, and the degraded feed is still reported
        flakyBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.flaky")) {
            ext.tester().awaitIdle();
        }
        Health downHealth = indicator.health();
        assertThat(downHealth.getStatus()).isEqualTo(Status.DOWN);
        assertThat(downHealth.getDetails()).containsEntry("degraded", true);
    }

    @Test
    void boundsItsQueriesSoALockedFeedTableCannotHangTheHealthCheck() throws Exception {
        VardeFeedHealthIndicator indicator =
            new VardeFeedHealthIndicator(feeds, InstantSource.system(), Duration.ofSeconds(1));
        try (Connection locker = ext.dataSource().getConnection(); Statement st = locker.createStatement()) {
            locker.setAutoCommit(false);
            st.execute("LOCK TABLE varde.feed IN ACCESS EXCLUSIVE MODE");
            try {
                Health health = CompletableFuture.supplyAsync(indicator::health).get(30, TimeUnit.SECONDS);
                assertThat(health.getStatus()).isEqualTo(Status.DOWN);
                assertThat(health.getDetails()).containsKey("error");
            } finally {
                locker.rollback();
            }
        }
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void pausedFeedWithDefaultIgnorePolicyStaysUpAndNotDegraded() {
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds);
        feeds.feed("flaky").pause("planned maintenance", "ops");

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("degraded", false);
        @SuppressWarnings("unchecked")
        Map<String, Object> flaky = (Map<String, Object>) ((Map<String, Object>) health.getDetails().get("feeds")).get("flaky");
        assertThat(flaky.get("feedPaused")).isEqualTo(true);
        assertThat(flaky.get("pausedReason")).isEqualTo("planned maintenance");
        assertThat(flaky.get("pausedBy")).isEqualTo("ops");
    }

    @Test
    void pausedFeedWithDegradedPolicyRespectsGracePeriodAndRecoversOnResume() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds, now::get);

        feeds.feed("degraded-on-pause").pause("deploy freeze", "alice");
        Instant pausedAt = feeds.feed("degraded-on-pause").status().pausedAt();
        assertThat(pausedAt).isNotNull();

        // Inside 5m grace period: UP and not degraded
        now.set(pausedAt.plus(Duration.ofMinutes(4)));
        Health withinGrace = indicator.health();
        assertThat(withinGrace.getStatus()).isEqualTo(Status.UP);
        assertThat(withinGrace.getDetails()).containsEntry("degraded", false);

        // At/past 5m grace period: UP with degraded=true
        now.set(pausedAt.plus(Duration.ofMinutes(5)));
        Health pastGrace = indicator.health();
        assertThat(pastGrace.getStatus()).isEqualTo(Status.UP);
        assertThat(pastGrace.getDetails()).containsEntry("degraded", true);
        @SuppressWarnings("unchecked")
        Map<String, Object> feedInfo = (Map<String, Object>) ((Map<String, Object>) pastGrace.getDetails().get("feeds"))
            .get("degraded-on-pause");
        assertThat(feedInfo.get("pauseHealth")).isEqualTo("DEGRADED");

        // Resuming restores degraded=false
        feeds.feed("degraded-on-pause").resume();
        Health resumed = indicator.health();
        assertThat(resumed.getStatus()).isEqualTo(Status.UP);
        assertThat(resumed.getDetails()).containsEntry("degraded", false);
    }

    @Test
    void pausedPartitionTriggersDegradedPolicy() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds, now::get);

        feeds.feed("degraded-on-pause").partition("default").pause("investigating", "bob");
        Instant pausedAt = feeds.feed("degraded-on-pause").status().partitions().getFirst().pausedAt();
        assertThat(pausedAt).isNotNull();

        now.set(pausedAt.plus(Duration.ofMinutes(6)));
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("degraded", true);
        @SuppressWarnings("unchecked")
        Map<String, Object> feedInfo = (Map<String, Object>) ((Map<String, Object>) health.getDetails().get("feeds"))
            .get("degraded-on-pause");
        assertThat(feedInfo.get("pausedPartitions").toString()).contains("investigating");
    }

    @Test
    void wholeFeedPauseWithDownPolicyReportsDownEvenWithZeroPartitions() {
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds);
        assertThat(feeds.feed("down-on-pause").status().partitions()).isEmpty();

        feeds.feed("down-on-pause").pause("halted", "ops");
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("degraded", false);
        @SuppressWarnings("unchecked")
        Map<String, Object> feedInfo = (Map<String, Object>) ((Map<String, Object>) health.getDetails().get("feeds"))
            .get("down-on-pause");
        assertThat(feedInfo.get("feedPaused")).isEqualTo(true);
        assertThat(feedInfo.get("pauseHealth")).isEqualTo("DOWN");
    }
}
