package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Locale;
import java.util.Objects;

import io.github.khopland.varde.feed.FeedObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;

/**
 * Micrometer metrics implementation of {@link FeedObserver} recording per-feed poll durations
 * ({@code varde.feed.poll.duration}), poll counts by outcome ({@code varde.feed.polls}), and
 * entry throughput counters ({@code varde.feed.entries.raw}, {@code varde.feed.entries.accepted},
 * {@code varde.feed.entries.ingested}, {@code varde.feed.entries.rejected}).
 *
 * <p>Tagged by {@code feed}, {@code replay}, and (for poll meters) {@code outcome}; partition is
 * intentionally omitted here to keep timer and counter cardinality bounded (per-partition gauges
 * live in {@link VardeFeedMetrics}).
 */
public final class MicrometerFeedObserver implements FeedObserver {

    private final MeterRegistry registry;

    public MicrometerFeedObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onPollCompleted(Poll poll) {
        Tags tags = Tags.of("feed", poll.feed(), "replay", Boolean.toString(poll.replay()));
        Tags withOutcome = tags.and("outcome", poll.outcome().name().toLowerCase(Locale.ROOT));
        Timer.builder("varde.feed.poll.duration")
            .description("Wall-clock duration of a page that a feed or replay read")
            .tags(withOutcome)
            .register(registry)
            .record(Duration.ofNanos(poll.durationNanos()));
        count("varde.feed.polls", "Number of feed polls by outcome", withOutcome, 1);
        count("varde.feed.entries.raw", "Entries read from the feed source", tags, poll.raw());
        count("varde.feed.entries.accepted", "Entries remaining after feed filtering", tags, poll.accepted());
        count("varde.feed.entries.ingested", "Entries processed after deduplication", tags, poll.ingested());
        count("varde.feed.entries.rejected", "Entries rejected or dead-lettered during polling", tags, poll.rejected());
    }

    private void count(String name, String description, Tags tags, int count) {
        if (count > 0) {
            Counter.builder(name).description(description).tags(tags).register(registry).increment(count);
        }
    }
}
