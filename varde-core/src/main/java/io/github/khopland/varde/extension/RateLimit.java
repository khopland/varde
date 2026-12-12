package io.github.khopland.varde.extension;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/**
 * Limits how many tasks per unit of time a topic starts on this node: a token bucket in front of the
 * claim, so tasks over the rate stay queued in Postgres instead of being claimed and held.
 *
 * <pre>{@code
 * RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)) // 100 tasks a second...
 *     .burst(20)                                                 // ...at most 20 at once
 *     .topics(EMAILS)
 *     .build();
 * Varde.builder(dataSource).extension(limit)...
 * }</pre>
 *
 * <p>Each claim takes a token per task and narrows the claim to the tokens available; the tokens a claim
 * did not use (fewer tasks were ready) are given back. With no tokens left, workers sleep until the next
 * one is due instead of polling Postgres. Tokens refill continuously at {@code permits / per}, up to
 * {@link Builder#burst} (default: {@code permits}).
 *
 * <p>By default every topic it applies to has a bucket of its own; {@link Builder#shared()} puts them all
 * on one bucket, for example several topics that call the same API. The limit is per node, held in
 * memory: with N nodes the cluster runs up to N times the rate.
 */
public final class RateLimit implements TopicExtension {

    private static final String SHARED = "";

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final double tokensPerNano;
    private final int burst;
    private final boolean shared;
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();
    private volatile InstantSource clock = InstantSource.system();

    private RateLimit(Builder builder) {
        this.name = builder.name;
        this.appliesTo = builder.appliesTo;
        this.tokensPerNano = builder.permits / (double) builder.per.toNanos();
        this.burst = builder.burst > 0 ? builder.burst : builder.permits;
        this.shared = builder.shared;
    }

    /** Allows {@code permits} tasks per {@code per}, for example {@code builder(100, Duration.ofSeconds(1))}. */
    public static Builder builder(int permits, Duration per) {
        return new Builder(permits, per);
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    @Override
    public void onStart(ExtensionContext context) {
        this.clock = context.clock();
        // Buckets made before start used the system clock; start them full on the engine clock
        buckets.clear();
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        String key = shared ? SHARED : topic;
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                return bucket(key).take(maxTasks);
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                if (claimed < allowed) {
                    bucket(key).refund(allowed - claimed);
                }
            }
        };
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(String topic) {
        return bucket(shared ? SHARED : topic).available();
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        buckets.entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .forEach(e -> out.put(e.getKey().isEmpty() ? "shared" : e.getKey(),
                String.format(Locale.ROOT, "%d/%d tokens", e.getValue().available(), burst)));
        return out;
    }

    private Bucket bucket(String key) {
        return buckets.computeIfAbsent(key, _ -> new Bucket(clock.instant()));
    }

    private final class Bucket {
        private double tokens;
        private Instant refilledAt;

        Bucket(Instant now) {
            this.tokens = burst;
            this.refilledAt = now;
        }

        synchronized ClaimGate.ClaimPermit take(int maxTasks) {
            refill();
            if (tokens < 1.0) {
                long nanos = (long) Math.ceil((1.0 - tokens) / tokensPerNano);
                return ClaimGate.ClaimPermit.defer(Duration.ofNanos(Math.max(1_000_000L, nanos)));
            }
            int granted = (int) Math.min(maxTasks, Math.floor(tokens));
            tokens -= granted;
            return ClaimGate.ClaimPermit.allow(granted);
        }

        synchronized void refund(int unused) {
            refill();
            tokens = Math.min(burst, tokens + unused);
        }

        synchronized int available() {
            refill();
            return (int) Math.floor(tokens);
        }

        /** Caller holds the monitor. */
        private void refill() {
            Instant now = clock.instant();
            long elapsed = Duration.between(refilledAt, now).toNanos();
            if (elapsed > 0) {
                tokens = Math.min(burst, tokens + elapsed * tokensPerNano);
                refilledAt = now;
            }
        }
    }

    public static final class Builder {
        private final int permits;
        private final Duration per;
        private String name = "rate-limit";
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;
        private int burst;
        private boolean shared;

        private Builder(int permits, Duration per) {
            if (permits < 1) {
                throw new IllegalArgumentException("permits must be >= 1");
            }
            Objects.requireNonNull(per, "per");
            if (per.isNegative() || per.isZero()) {
                throw new IllegalArgumentException("per must be > 0");
            }
            this.permits = permits;
            this.per = per;
        }

        /** Name in logs and diagnostics (default {@code rate-limit}); give each instance its own. */
        public Builder name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return this;
        }

        /** Only these topics are limited (default: every topic this node processes). */
        public Builder topics(TopicRef<?>... topics) {
            Set<String> names = new HashSet<>();
            for (TopicRef<?> topic : topics) {
                names.add(Objects.requireNonNull(topic, "topic").name());
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Only topics matching this predicate are limited. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /** Most tasks that may start at once after an idle period (default: {@code permits}). */
        public Builder burst(int burst) {
            if (burst < 1) {
                throw new IllegalArgumentException("burst must be >= 1");
            }
            this.burst = burst;
            return this;
        }

        /** One bucket for every topic it applies to, instead of one per topic. */
        public Builder shared() {
            this.shared = true;
            return this;
        }

        public RateLimit build() {
            return new RateLimit(this);
        }
    }
}
