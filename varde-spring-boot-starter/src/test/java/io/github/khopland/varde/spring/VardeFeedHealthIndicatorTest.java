package io.github.khopland.varde.spring;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

import static org.assertj.core.api.Assertions.assertThat;

class VardeFeedHealthIndicatorTest {

    private static final TopicRef<String> TARGET = TopicRef.of("health-target", String.class);
    private static final TopicRef<String> POLLS = TopicRef.of("feed.flaky", String.class);

    private final AtomicBoolean broken = new AtomicBoolean();
    private final VardeFeeds feeds = VardeFeeds.of(Feed.of("flaky", new CursorSource<String, Long>() {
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
    }).to(TARGET, s -> s));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds));

    @Test
    void reportsDownWithTheErrorWhileAPartitionIsFailing() {
        VardeFeedHealthIndicator indicator = new VardeFeedHealthIndicator(feeds);
        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);

        broken.set(true);
        try (var _ = ext.tester().claimOnly(POLLS)) {
            ext.tester().awaitIdle();
        }
        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        @SuppressWarnings("unchecked")
        Map<String, Object> flaky = (Map<String, Object>) ((Map<String, Object>) health.getDetails().get("feeds")).get("flaky");
        assertThat(flaky.get("failing").toString()).contains("upstream schema changed");
    }
}
