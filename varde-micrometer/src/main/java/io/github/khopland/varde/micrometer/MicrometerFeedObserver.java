package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.feed.FeedObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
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
    private final Map<String, Timer> timers = new ConcurrentHashMap<>();
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public MicrometerFeedObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onPollCompleted(
        String feed,
        String partition,
        boolean replay,
        PollOutcome outcome,
        int rawCount,
        int acceptedCount,
        int ingestedCount,
        int rejectedCount,
        long durationNanos
    ) {
        String outcomeTag = outcome.name().toLowerCase(Locale.ROOT);
        String replayTag = Boolean.toString(replay);

        timers.computeIfAbsent("poll:" + feed + ":" + outcomeTag + ":" + replayTag, _ ->
            Timer.builder("varde.feed.poll.duration")
                .description("Wall-clock duration of a single feed poll or replay step")
                .tag("feed", feed)
                .tag("outcome", outcomeTag)
                .tag("replay", replayTag)
                .register(registry)
        ).record(Duration.ofNanos(Math.max(0L, durationNanos)));

        counters.computeIfAbsent("polls:" + feed + ":" + outcomeTag + ":" + replayTag, _ ->
            Counter.builder("varde.feed.polls")
                .description("Number of feed polls by outcome")
                .tag("feed", feed)
                .tag("outcome", outcomeTag)
                .tag("replay", replayTag)
                .register(registry)
        ).increment();

        if (rawCount > 0) {
            entryCounter("varde.feed.entries.raw", "Entries read from the feed source", feed, replayTag)
                .increment(rawCount);
        }
        if (acceptedCount > 0) {
            entryCounter("varde.feed.entries.accepted", "Entries remaining after feed filtering", feed, replayTag)
                .increment(acceptedCount);
        }
        if (ingestedCount > 0) {
            entryCounter("varde.feed.entries.ingested", "Entries processed after deduplication", feed, replayTag)
                .increment(ingestedCount);
        }
        if (rejectedCount > 0) {
            entryCounter("varde.feed.entries.rejected", "Entries rejected or dead-lettered during polling", feed, replayTag)
                .increment(rejectedCount);
        }
    }

    private Counter entryCounter(String name, String description, String feed, String replayTag) {
        return counters.computeIfAbsent(name + ":" + feed + ":" + replayTag, _ ->
            Counter.builder(name)
                .description(description)
                .tag("feed", feed)
                .tag("replay", replayTag)
                .register(registry)
        );
    }
}
