package io.github.khopland.varde.feed.test;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** An append wakes the sinks of its feed, which would otherwise poll after an hour. */
@Timeout(60)
final class SinkWakeTest {

    interface Signals extends PublishedFeed<String> {}

    private final BlockingQueue<String> sent = new LinkedBlockingQueue<>();
    private final VardeFeeds feeds = VardeFeeds.builder()
        .defaultFeedOptions(o -> o.pollInterval(Duration.ofHours(1)))
        .publish(FeedPublication.of(Signals.class).to("queue", events -> events.forEach(event -> sent.add(event.value()))))
        .build();
    private final Signals signals = feeds.publisher(Signals.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.configure(feeds).handler(new Work()));

    final class Work implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            signals.append(null, task.identifier());
            return Decision.success();
        }
    }

    @Test
    void everyAppendWakesTheSinks() throws Exception {
        for (int i = 0; i < 20; i++) {
            signals.append(null, "alone " + i);
            assertThat(sent.poll(20, TimeUnit.SECONDS)).isEqualTo("alone " + i);
        }
        ext.varde().push(Work.class, "in a task", "x");
        assertThat(sent.poll(20, TimeUnit.SECONDS)).isEqualTo("in a task");
        try (Connection conn = ext.dataSource().getConnection()) {
            signals.on(conn).append(null, "on a connection");
        }
        assertThat(sent.poll(20, TimeUnit.SECONDS)).isEqualTo("on a connection");
    }
}
