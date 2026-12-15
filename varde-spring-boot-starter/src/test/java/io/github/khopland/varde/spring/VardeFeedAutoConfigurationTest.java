package io.github.khopland.varde.spring;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeFeedAutoConfiguration.class,
            VardeFeedHealthAutoConfiguration.class,
            VardeFeedMetricsAutoConfiguration.class
        ))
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
    void backsOffWhenDisabled() {
        runner.withPropertyValues("varde.feed.enabled=false").run(ctx -> {
            assertThat(ctx).doesNotHaveBean(VardeFeeds.class);
        });
    }

    @Test
    void collectsFeedConfigurers() {
        runner.withUserConfiguration(FeedConfigurerConfig.class).run(ctx -> {
            VardeFeeds feeds = ctx.getBean(VardeFeeds.class);
            assertThat(feeds.feeds()).extracting(Feed::name)
                .containsExactlyInAnyOrder("sample", "from-configurer");
        });
    }

    static CursorSource<String, Long> emptySource() {
        return new CursorSource<>() {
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

    @Configuration
    static class FeedConfig {
        @Bean
        Feed<String> sampleFeed() {
            TopicRef<String> target = TopicRef.of("sample-target", String.class);
            return Feed.of("sample", emptySource()).to(target, s -> s);
        }
    }

    @Configuration
    static class FeedConfigurerConfig {
        @Bean
        FeedConfigurer extraFeed() {
            TopicRef<String> target = TopicRef.of("extra-target", String.class);
            return builder -> builder.feed(Feed.of("from-configurer", emptySource()).to(target, s -> s));
        }
    }
}
