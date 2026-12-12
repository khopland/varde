package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedMetricsTest {

    private static final TopicRef<String> OUT = TopicRef.of("metrics-out", String.class);

    private final VardeFeeds feeds = VardeFeeds.builder()
        .autoStart(false)
        .feed(Feed.of("lagging", new LaggingSource()).to(OUT, e -> e))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds)
            .topic(OUT, TopicOptions.defaults(), task -> Decision.success()));

    @Test
    void partitionGaugesAppearOnceFeedsStartAfterBinding() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        // Bound before the feeds run, as under Spring Boot (beans are made before Varde starts).
        new VardeFeedMetrics(feeds, Duration.ZERO).bindTo(registry);
        assertThat(registry.find("varde.feed.lag").gauge()).isNull();

        feeds.start();
        // A scrape reads varde.feed.count, which finds the partitions the feeds now have.
        assertThat(registry.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
        assertThat(registry.get("varde.feed.lag").tag("feed", "lagging").tag("partition", "0").gauge().value())
            .isEqualTo(7.0);
        assertThat(registry.get("varde.feed.paused").tag("feed", "lagging").gauge().value()).isZero();
        assertThat(registry.get("varde.feed.failing").tag("feed", "lagging").gauge().value()).isZero();
        assertThat(registry.get("varde.feed.items.rejected").tag("feed", "lagging").gauge().value()).isZero();
    }

    private static final class LaggingSource implements CursorSource<String, Long>, Lag<Long> {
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

        @Override
        public long behind(String partition, Long cursor) {
            return 7;
        }

        @Override
        public List<String> partitions() {
            return List.of("0");
        }
    }
}
