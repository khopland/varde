package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.github.khopland.varde.extension.ClaimGate.ClaimPermit;

/** Token buckets in this node's memory, full to begin with. */
final class LocalBuckets implements TokenBuckets {

    private final InstantSource clock;
    private final Function<String, Rate> rates;
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

    LocalBuckets(InstantSource clock, Function<String, Rate> rates) {
        this.clock = clock;
        this.rates = rates;
    }

    @Override
    public ClaimPermit take(String key, String topic, int maxTasks) {
        return buckets.computeIfAbsent(key, Bucket::new).take(topic, maxTasks);
    }

    @Override
    public Set<String> refund(String key, String topic, int unused, boolean claimedNothing) {
        return buckets.computeIfAbsent(key, Bucket::new).refund(topic, unused, claimedNothing);
    }

    @Override
    public int available(String key) {
        // A bucket exists once a worker has claimed through it; until then it would be full
        Bucket bucket = buckets.get(key);
        return bucket != null ? bucket.available() : rates.apply(key).burst();
    }

    @Override
    public List<String> keys() {
        return buckets.keySet().stream().sorted().toList();
    }

    @Override
    public void fill() {
        buckets.values().forEach(Bucket::available);
    }

    private final class Bucket {
        private final String key;
        private final Set<String> waiting = new HashSet<>();
        private double tokens;
        private Instant filledAt;

        Bucket(String key) {
            this.key = key;
            this.tokens = rates.apply(key).burst();
            this.filledAt = clock.instant();
        }

        synchronized ClaimPermit take(String topic, int maxTasks) {
            Rate rate = fill();
            if (tokens < 1.0) {
                waiting.add(topic);
                return ClaimPermit.defer(rate.untilWorthwhile(tokens, maxTasks));
            }
            int granted = (int) Math.min(maxTasks, tokens);
            tokens -= granted;
            return ClaimPermit.allow(granted);
        }

        synchronized Set<String> refund(String topic, int unused, boolean claimedNothing) {
            tokens = Math.min(fill().burst(), tokens + unused);
            return wake(waiting, topic, claimedNothing);
        }

        synchronized int available() {
            fill();
            return (int) tokens;
        }

        private Rate fill() {
            Rate rate = rates.apply(key);
            Instant now = clock.instant();
            // The database's clock, which this follows, may be set back: then the time starts over from there
            double elapsed = Math.max(0, Duration.between(filledAt, now).toNanos());
            tokens = Math.min(rate.burst(), tokens + elapsed * rate.permits() / rate.per().toNanos());
            filledAt = now;
            return rate;
        }
    }

    /** Empties {@code waiting}, and returns whom of them to wake. */
    static Set<String> wake(Set<String> waiting, String topic, boolean claimedNothing) {
        if (claimedNothing) {
            waiting.remove(topic);
        }
        Set<String> wake = Set.copyOf(waiting);
        waiting.clear();
        return wake;
    }
}
