package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedHealthOnError;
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
            options.healthOnError(FeedHealthOnError.DEGRADED)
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
            options.healthOnError(FeedHealthOnError.IGNORE);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(Target.class, entry, entry);
        }
    }

    private final AtomicBoolean flakyBroken = new AtomicBoolean();
    private final AtomicBoolean degradedBroken = new AtomicBoolean();
    private final AtomicBoolean ignoredBroken = new AtomicBoolean();
    private final VardeFeeds feeds = VardeFeeds.of(
        new FlakyFeed(flakyBroken),
        new DegradedFeed(degradedBroken),
        new IgnoredFeed(ignoredBroken)
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds));

    @Test
    void reportsDownWithTheErrorWhileAPartitionIsFailing() {
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

        flakyBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.flaky")) {
            ext.tester().awaitIdle();
        }
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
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
        @SuppressWarnings("unchecked")
        Map<String, Object> ignoredDetails =
            (Map<String, Object>) ((Map<String, Object>) ignoredHealth.getDetails().get("feeds")).get("ignored-feed");
        assertThat(ignoredDetails.get("failing").toString()).contains("upstream schema changed");

        // DEGRADED with 5m grace period stays UP within the grace window, then becomes DEGRADED
        degradedBroken.set(true);
        try (var _ = ext.tester().claimOnly("feed.degraded-feed")) {
            ext.tester().awaitIdle();
        }
        now.set(Instant.now());
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

        now.set(Instant.now().plus(Duration.ofMinutes(6)));
        assertThat(indicator.health().getStatus()).isEqualTo(VardeFeedHealthIndicator.DEGRADED);
    }
}
