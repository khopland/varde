package io.github.khopland.varde.spring;

import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedHealthOnError;
import io.github.khopland.varde.feed.FeedHealthOnPause;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.micrometer.MicrometerFeedObserver;
import io.github.khopland.varde.micrometer.ObservationFeedObserver;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeFeedAutoConfiguration.class,
            VardeFeedHealthAutoConfiguration.class,
            VardeFeedMetricsAutoConfiguration.class
        ))
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
        .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
        .withUserConfiguration(FeedConfig.class);

    @Test
    void registersFeedBeansHealthAndMetrics() {
        runner.run(ctx -> {
            assertThat(ctx).hasSingleBean(VardeFeeds.class);
            assertThat(ctx).hasBean("vardeFeedsConfigurer");
            assertThat(ctx).hasSingleBean(VardeFeedHealthIndicator.class);
            assertThat(ctx).hasSingleBean(VardeFeedMetrics.class);
            VardeFeeds feeds = ctx.getBean(VardeFeeds.class);
            assertThat(feeds.feeds()).extracting(Feed::name).containsExactly("sample");
            assertThat(ctx.getBean(VardeFeedHealthIndicator.class).health().getStatus()).isEqualTo(Status.UNKNOWN);
            SimpleMeterRegistry registry = ctx.getBean(SimpleMeterRegistry.class);
            assertThat(registry.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
        });
    }

    @Test
    void configuresHowLongDeduplicationKeysAreKept() {
        runner.withPropertyValues("varde.feed.defaults.dedup-retention=10d").run(ctx ->
            assertThat(ctx.getBean(VardeFeeds.class).feeds().getFirst().options().dedupRetention()).isEqualTo(Duration.ofDays(10)));
        runner.withPropertyValues(
            "varde.feed.defaults.dedup-retention=10d",
            "varde.feed.feeds.sample.dedup-retention=2d"
        ).run(ctx ->
            assertThat(ctx.getBean(VardeFeeds.class).feeds().getFirst().options().dedupRetention()).isEqualTo(Duration.ofDays(2)));
    }

    @Test
    void bindsNewHealthStopDedupAndRetryOverridesAndWiresFeedObservers() {
        runner.withConfiguration(AutoConfigurations.of(
                VardeFeedMicrometerAutoConfiguration.class,
                VardeFeedObservationAutoConfiguration.class
            ))
            .withBean(ObservationRegistry.class, ObservationRegistry::create)
            .withPropertyValues(
                "varde.feed.defaults.dedup-scope=RUN",
                "varde.feed.defaults.health-on-error=DEGRADED",
                "varde.feed.defaults.health-grace-period=3m",
                "varde.feed.defaults.max-consecutive-failures=5",
                "varde.feed.defaults.retry.max-attempts=8",
                "varde.feed.defaults.retry.initial-delay=2s",
                "varde.feed.feeds.sample.health-on-error=IGNORE",
                "varde.feed.feeds.sample.retry.max-delay=2m"
            )
            .run(ctx -> {
                assertThat(ctx).hasSingleBean(MicrometerFeedObserver.class);
                assertThat(ctx).hasSingleBean(ObservationFeedObserver.class);
                FeedOptions opts = ctx.getBean(VardeFeeds.class).feeds().getFirst().options();
                assertThat(opts.dedupScope()).isEqualTo(DedupScope.RUN);
                assertThat(opts.healthOnError()).isEqualTo(FeedHealthOnError.IGNORE);
                assertThat(opts.healthGracePeriod()).isEqualTo(Duration.ofMinutes(3));
                assertThat(opts.maxConsecutiveFailures()).isEqualTo(5);
                assertThat(opts.retryPolicy()).isNotNull();
                assertThat(opts.retryPolicy().maxAttempts()).isEqualTo(8);
                assertThat(opts.retryPolicy().initialDelay()).isEqualTo(Duration.ofSeconds(2));
                assertThat(opts.retryPolicy().maxDelay()).isEqualTo(Duration.ofMinutes(2));
            });
    }

    @Test
    void configuresPausedFeedHealthPolicyAndGracePeriod() {
        runner.withPropertyValues(
            "varde.feed.defaults.health-on-pause=degraded",
            "varde.feed.defaults.pause-grace-period=5m"
        ).run(ctx -> {
            FeedOptions opts = ctx.getBean(VardeFeeds.class).feeds().getFirst().options();
            assertThat(opts.healthOnPause()).isEqualTo(FeedHealthOnPause.DEGRADED);
            assertThat(opts.pauseGracePeriod()).isEqualTo(Duration.ofMinutes(5));
        });
        runner.withPropertyValues(
            "varde.feed.defaults.health-on-pause=degraded",
            "varde.feed.feeds.sample.health-on-pause=down",
            "varde.feed.feeds.sample.pause-grace-period=30s"
        ).run(ctx -> {
            FeedOptions opts = ctx.getBean(VardeFeeds.class).feeds().getFirst().options();
            assertThat(opts.healthOnPause()).isEqualTo(FeedHealthOnPause.DOWN);
            assertThat(opts.pauseGracePeriod()).isEqualTo(Duration.ofSeconds(30));
        });
    }

    @Test
    void backsOffWhenDisabled() {
        runner.withPropertyValues("varde.feed.enabled=false").run(ctx -> {
            assertThat(ctx).doesNotHaveBean(VardeFeeds.class);
        });
    }

    @VardeName("sample-target")
    interface SampleTarget extends TopicSpec<String> {}

    /** Named {@code sample} by convention: the {@code Feed} suffix is stripped. */
    static class SampleFeed implements FeedHandler<String> {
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
                    return Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(SampleTarget.class, entry, entry);
        }
    }

    @Configuration
    static class FeedConfig {
        @Bean
        SampleFeed sampleFeed() {
            return new SampleFeed();
        }
    }
}
