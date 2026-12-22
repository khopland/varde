package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.junit.VardeExtension;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeFeedMetricsTest {

    @VardeName("metrics-out")
    static final class OutHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("lagging")
    static final class LaggingFeed implements FeedHandler<String> {
        private final AtomicBoolean fail = new AtomicBoolean();
        private final List<String> nextBatch = new CopyOnWriteArrayList<>();

        @Override
        public FeedSource source() {
            return new LaggingSource(fail, nextBatch);
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {
            ctx.push(OutHandler.class, entry, entry);
        }
    }

    private final SimpleMeterRegistry observerRegistry = new SimpleMeterRegistry();
    private final ObservationRegistry observationRegistry = ObservationRegistry.create();
    private final List<Observation.Context> stoppedObservations = new CopyOnWriteArrayList<>();
    private final LaggingFeed laggingFeed = new LaggingFeed();

    private final VardeFeeds feeds = buildFeeds();

    private VardeFeeds buildFeeds() {
        observationRegistry.observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return true;
            }

            @Override
            public void onStop(Observation.Context context) {
                stoppedObservations.add(context);
            }
        });
        return VardeFeeds.builder()
            .autoStart(false)
            .observer(new MicrometerFeedObserver(observerRegistry))
            .observer(new ObservationFeedObserver(observationRegistry))
            .handler(laggingFeed)
            .build();
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.configure(feeds)
            .handler(new OutHandler()));

    @Test
    void partitionGaugesAppearOnceFeedsStartAfterBinding() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        // Bound before the feeds run, as under Spring Boot (beans are made before Varde starts).
        try (VardeFeedMetrics metrics = new VardeFeedMetrics(feeds, Duration.ofMinutes(1))) {
            metrics.bindTo(registry);
            assertThat(registry.find("varde.feed.lag").gauge()).isNull();

            feeds.start();
            // The background refresh finds the partitions the feeds now have; refreshNow() does it now.
            metrics.refreshNow();
            assertThat(registry.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
            assertThat(registry.get("varde.feed.lag").tag("feed", "lagging").tag("partition", "0").gauge().value())
                .isEqualTo(7.0);
            assertThat(registry.get("varde.feed.paused").tag("feed", "lagging").gauge().value()).isZero();
            assertThat(registry.get("varde.feed.failing").tag("feed", "lagging").gauge().value()).isZero();
            assertThat(registry.get("varde.feed.items.rejected").tag("feed", "lagging").gauge().value()).isZero();
        }
    }

    @Test
    void cursorAgeIsMeasuredAgainstTheDatabaseClockInSeconds() {
        feeds.start();
        laggingFeed.nextBatch.addAll(List.of("a", "b"));
        try (var _ = ext.tester().claimOnly("feed.lagging")) {
            ext.tester().awaitIdle();
        }
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (VardeFeedMetrics metrics = new VardeFeedMetrics(feeds, Duration.ofMinutes(1))) {
            metrics.bindTo(registry);
            metrics.refreshNow();
            var age = registry.get("varde.feed.cursor.age.seconds").tag("feed", "lagging").tag("partition", "0").gauge();
            assertThat(age.getId().getBaseUnit()).isEqualTo("seconds");
            assertThat(age.value()).isBetween(0.0, 60.0);

            // The engine's clock (the database's, moved by the test) is what counts, not this JVM's
            ext.tester().advanceClock(Duration.ofHours(1));
            metrics.refreshNow();
            assertThat(age.value()).isBetween(3600.0, 3660.0);
        }
    }

    @Test
    void builderTakesTheQueueMetricsSettings() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (VardeFeedMetrics metrics = VardeFeedMetrics.builder(feeds)
            .refreshInterval(Duration.ofSeconds(2))
            .queryTimeout(Duration.ZERO)
            .backoffFactor(1.5)
            .maxRefreshInterval(Duration.ofSeconds(3))
            .build()) {
            feeds.start();
            metrics.bindTo(registry);
            metrics.refreshNow();

            assertThat(registry.get(VardeFeedMetrics.FEEDS).gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeFeedMetrics.LAG).tag("feed", "lagging").gauge().value()).isEqualTo(7.0);
            assertThat(registry.get(VardeFeedMetrics.CURSOR_AGE_SECONDS).tag("feed", "lagging").gauge()).isNotNull();
            assertThat(metrics.lastRefreshDuration().isNegative()).isFalse();
            assertThat(metrics.nextRefreshDelay()).isBetween(Duration.ofSeconds(2), Duration.ofSeconds(3));
        }
    }

    @Test
    void builderRejectsBadSettings() {
        assertThatThrownBy(() -> VardeFeedMetrics.builder(feeds).backoffFactor(0.5).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeFeedMetrics.builder(feeds).queryTimeout(Duration.ofSeconds(-1)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeFeedMetrics.builder(feeds)
            .refreshInterval(Duration.ofMinutes(1)).maxRefreshInterval(Duration.ofSeconds(1)).build())
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void observerRecordsPollTimersOutcomeEntryCountersAndObservations() {
        feeds.start();
        laggingFeed.nextBatch.addAll(List.of("a", "b"));
        try (var _ = ext.tester().claimOnly("feed.lagging")) {
            ext.tester().awaitIdle();
        }

        assertThat(observerRegistry.get("varde.feed.poll.duration")
            .tag("feed", "lagging").tag("replay", "false").tag("outcome", "processed").timer().count())
            .isEqualTo(1);
        assertThat(observerRegistry.get("varde.feed.polls")
            .tag("feed", "lagging").tag("replay", "false").tag("outcome", "processed").counter().count())
            .isEqualTo(1.0);
        assertThat(observerRegistry.get("varde.feed.entries.raw")
            .tag("feed", "lagging").tag("replay", "false").counter().count())
            .isEqualTo(2.0);
        assertThat(observerRegistry.get("varde.feed.entries.ingested")
            .tag("feed", "lagging").tag("replay", "false").counter().count())
            .isEqualTo(2.0);

        // Next poll returns empty
        feeds.feed("lagging").pollNow();
        try (var _ = ext.tester().claimOnly("feed.lagging")) {
            ext.tester().awaitIdle();
        }
        assertThat(observerRegistry.get("varde.feed.polls")
            .tag("feed", "lagging").tag("replay", "false").tag("outcome", "empty").counter().count())
            .isEqualTo(1.0);

        // Next poll throws -> failed outcome + observation error
        laggingFeed.fail.set(true);
        feeds.feed("lagging").pollNow();
        try (var _ = ext.tester().claimOnly("feed.lagging")) {
            ext.tester().awaitIdle();
        }
        assertThat(observerRegistry.get("varde.feed.polls")
            .tag("feed", "lagging").tag("replay", "false").tag("outcome", "failed").counter().count())
            .isEqualTo(1.0);

        assertThat(stoppedObservations)
            .extracting(Observation.Context::getName)
            .contains("varde.feed.poll");
        assertThat(stoppedObservations)
            .anySatisfy(ctx -> {
                assertThat(ctx.getLowCardinalityKeyValue("feed").getValue()).isEqualTo("lagging");
                assertThat(ctx.getLowCardinalityKeyValue("replay").getValue()).isEqualTo("false");
                assertThat(ctx.getHighCardinalityKeyValue("partition").getValue()).isEqualTo("0");
                assertThat(ctx.getError()).isInstanceOf(IllegalStateException.class);
            });
    }

    @Test
    void observerDirectPollResultRecordsRejectedAndReplayTags() {
        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        MicrometerFeedObserver observer = new MicrometerFeedObserver(reg);
        observer.onPollCompleted(new FeedObserver.Poll(
            "orders", "p0", true, FeedObserver.PollOutcome.PROCESSED,
            5, 4, 3, 1, Duration.ofMillis(12).toNanos()
        ));

        assertThat(reg.get("varde.feed.entries.raw").tag("feed", "orders").tag("replay", "true").counter().count())
            .isEqualTo(5.0);
        assertThat(reg.get("varde.feed.entries.accepted").tag("feed", "orders").tag("replay", "true").counter().count())
            .isEqualTo(4.0);
        assertThat(reg.get("varde.feed.entries.ingested").tag("feed", "orders").tag("replay", "true").counter().count())
            .isEqualTo(3.0);
        assertThat(reg.get("varde.feed.entries.rejected").tag("feed", "orders").tag("replay", "true").counter().count())
            .isEqualTo(1.0);
    }

    private static final class LaggingSource implements CursorSource<String, Long>, Lag<Long> {
        private final AtomicBoolean fail;
        private final List<String> nextBatch;

        LaggingSource(AtomicBoolean fail, List<String> nextBatch) {
            this.fail = fail;
            this.nextBatch = nextBatch;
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
            if (fail.get()) {
                throw new IllegalStateException("source unavailable");
            }
            if (nextBatch.isEmpty()) {
                return Page.empty(cursor);
            }
            List<String> items = List.copyOf(nextBatch);
            nextBatch.clear();
            return new Page<>(items, cursor + items.size(), false);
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
