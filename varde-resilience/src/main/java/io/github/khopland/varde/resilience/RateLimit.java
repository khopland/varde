package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.InstantSource;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Limits how many tasks per unit of time a topic starts: a token bucket in front of the claim, so tasks
 * over the rate stay queued in Postgres instead of being claimed and held.
 *
 * <pre>{@code
 * RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)) // 100 tasks a second...
 *     .burst(20)                                                 // ...at most 20 at once
 *     .name("email-api").acrossNodes()                           // on all nodes together
 *     .topics(EmailHandler.class)
 *     .build();
 * Varde.builder(dataSource).extension(limit)...
 * }</pre>
 *
 * <p>Each claim takes a token per task and narrows the claim to the tokens available; the tokens a claim
 * did not use (fewer tasks were ready) are given back. With no tokens left, workers sleep until new ones are due instead of
 * polling Postgres: until the next one, or with more than 20 a second, for about 50 ms, so that a backlog is claimed a few
 * tasks at a time. Tokens refill continuously at {@code permits / per}, up to {@link Builder#burst} (default:
 * {@code permits}).
 *
 * <p>By default every topic it applies to has a bucket of its own; {@link Builder#shared()} puts them all
 * on one bucket, for example several topics that call the same API.
 *
 * <p>By default buckets are held in memory on each node, so with N nodes the cluster runs up to N times the
 * rate. {@link Builder#acrossNodes()} keeps them in Postgres instead, for one rate and one burst on all nodes together.
 *
 * <p>{@link #update(int, Duration)} changes the rate at runtime on the node it is called on, and
 * {@link Builder#syncFromDatabase()} lets an operator change it on every node.
 */
public final class RateLimit implements TopicExtension {

    /** The key of the bucket that all topics share. */
    static final String SHARED = "";

    private static final Logger log = LoggerFactory.getLogger(RateLimit.class);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final boolean shared;
    private final boolean acrossNodes;
    private final @Nullable Duration syncEvery;
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private final LongAdder deferredCount = new LongAdder();
    private volatile Rate rate;
    private volatile TokenBuckets buckets = new LocalBuckets(InstantSource.system(), this::rateOf); // until it starts
    private volatile @Nullable RateOverrides overrides;
    private volatile @Nullable ExtensionContext context;

    private RateLimit(Builder builder) {
        this.name = builder.nameOrDefault();
        this.appliesTo = builder.appliesTo;
        this.rate = builder.rate;
        this.shared = builder.shared;
        this.acrossNodes = builder.acrossNodes;
        this.syncEvery = builder.syncEvery;
    }

    /** Allows {@code permits} tasks per {@code per}, for example {@code builder(100, Duration.ofSeconds(1))}. */
    public static Builder builder(int permits, Duration per) {
        return new Builder(Rate.of(permits, per));
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean appliesTo(String topic, TopicOptions options) {
        return appliesTo.test(topic, options);
    }

    /** A limit in the database belongs to a topic, so a shared limit that can be set there needs one with its name. */
    @Override
    public void onBeforeStart(InternalTopicRegistrar registrar) {
        if (shared && syncEvery != null) {
            registrar.register(InternalTopic.producerOnly(name, TypeRef.of(Void.class), null));
        }
    }

    @Override
    public void onStart(ExtensionContext context) {
        overrides = syncEvery != null
            ? new RateOverrides(name, syncEvery, context.admin(), context.clock(), this::change) : null;
        buckets = acrossNodes ? new PostgresBuckets(name, context, this::rateOf) : new LocalBuckets(context.clock(), this::rateOf);
        this.context = context;
    }

    @Override
    public void onClose() {
        context = null;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        gatedTopics.add(topic);
        String key = shared ? SHARED : topic;
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                RateOverrides synced = overrides;
                if (synced != null) {
                    synced.refreshIfDue();
                }
                ClaimPermit permit = buckets.take(key, topic, maxTasks);
                if (permit instanceof ClaimPermit.Defer) {
                    deferredCount.increment();
                }
                return synced != null ? synced.untilDue(permit) : permit;
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                if (claimed < allowed) {
                    wake(buckets.refund(key, topic, allowed - claimed, claimed == 0));
                }
            }
        };
    }

    /**
     * Changes the rate on this node, keeping an explicit {@link Builder#burst}; without one the burst follows
     * {@code permits}. It takes effect at the next claim: tokens earned so far count at the old rate, the
     * bucket is cut to a smaller burst, and the limited topics are woken so a worker waiting under the old
     * rate claims under the new one at once. Other nodes are not told: call it on each node (for example
     * from your configuration's change listener), or use {@link Builder#syncFromDatabase()} with
     * {@link io.github.khopland.varde.TopicAdmin#setRateLimit}.
     */
    public void update(int permits, Duration per) {
        update(rate.with(permits, per));
    }

    /** Like {@link #update(int, Duration)}, also setting the burst. */
    public void update(int permits, Duration per, int burst) {
        update(Rate.of(permits, per, burst));
    }

    private void update(Rate next) {
        change(() -> rate = next);
        log.info("Rate limit '{}' changed to {}", name, next.describe());
    }

    /** Credits the time until now at the old rate before {@code change} makes it another. */
    private void change(Runnable change) {
        synchronized (this) {
            buckets.fill();
            change.run();
        }
        wake(gatedTopics);
    }

    private void wake(Collection<String> topics) {
        ExtensionContext started = context;
        if (started != null) {
            topics.forEach(started::wakeTopic);
        }
    }

    /** Tasks allowed per {@link #per()}, across the cluster with {@link Builder#acrossNodes()}. */
    public int permits() {
        return rate.permits();
    }

    /** The period {@link #permits()} applies to. */
    public Duration per() {
        return rate.per();
    }

    /** Most tasks that may start at once after an idle period. */
    public int burst() {
        return rate.burst();
    }

    /** True when this rate limit keeps its token buckets in Postgres for all nodes. */
    public boolean isAcrossNodes() {
        return acrossNodes;
    }

    /** True when all matching topics share a single token bucket. */
    public boolean isShared() {
        return shared;
    }

    /** Total number of times a claim was deferred by this rate limit on this node. */
    public long deferredCount() {
        return deferredCount.sum();
    }

    /** Snapshot of topics currently gated by this rate limit on this node. */
    public Set<String> gatedTopics() {
        return Set.copyOf(gatedTopics);
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(Class<? extends TopicSpec<?>> topic) {
        return available(SpecResolver.topicName(topic));
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(String topic) {
        Objects.requireNonNull(topic, "topic");
        return buckets.available(shared ? SHARED : topic);
    }

    /** Whether an operator has set another limit for {@code topic} (or for this shared limit) in the database. */
    public boolean hasOverride(Class<? extends TopicSpec<?>> topic) {
        return hasOverride(SpecResolver.topicName(topic));
    }

    /** Whether an operator has set another limit for {@code topic} (or for this shared limit) in the database. */
    public boolean hasOverride(String topic) {
        Objects.requireNonNull(topic, "topic");
        return override(shared ? SHARED : topic) != null;
    }

    /** Reads the limits set in the database now, with {@link Builder#syncFromDatabase()}. */
    public void refreshOverrides() {
        RateOverrides synced = overrides;
        if (synced != null) {
            synced.refresh();
        }
    }

    private @Nullable Rate override(String key) {
        RateOverrides synced = overrides;
        return synced == null ? null : synced.get(key.equals(SHARED) ? name : key);
    }

    private Rate rateOf(String key) {
        Rate override = override(key);
        return override != null ? override : rate;
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("rate", rate.describe());
        if (acrossNodes) {
            out.put("mode", "cluster-wide (postgres)");
        }
        RateOverrides synced = overrides;
        if (synced != null) {
            out.put("dbOverrides", synced.size() == 0 ? "none" : synced.size() + " active");
        }
        for (String key : buckets.keys()) {
            Rate override = override(key);
            out.put(key.equals(SHARED) ? "shared" : key, buckets.available(key) + "/" + rateOf(key).burst() + " tokens"
                + (override == null ? "" : " (override: " + override.describe() + ")"));
        }
        return out;
    }

    public static final class Builder extends ExtensionBuilder<Builder> {
        private Rate rate;
        private boolean shared;
        private boolean acrossNodes;
        private @Nullable Duration syncEvery;

        private Builder(Rate rate) {
            super("rate-limit");
            this.rate = rate;
        }

        @Override
        Builder self() {
            return this;
        }

        /** Most tasks that may start at once after an idle period (default: {@code permits}). */
        public Builder burst(int burst) {
            this.rate = Rate.of(rate.permits(), rate.per(), burst);
            return this;
        }

        /** One bucket for every topic it applies to, instead of one per topic. */
        public Builder shared() {
            this.shared = true;
            return this;
        }

        /**
         * Makes the limit one for all nodes together, by keeping the buckets in Postgres. Nodes that don't process the topic
         * take nothing from them. Nodes share a bucket by the limit's {@link #name}, which this needs, and should agree on the
         * rate.
         *
         * <p>Each claim costs a statement on {@code varde.rate_limit_bucket}, and another if it got fewer tasks than it asked
         * for. They don't wait for the disk, so a few tokens may be spent twice after a crash of Postgres.
         */
        public Builder acrossNodes() {
            this.acrossNodes = true;
            return this;
        }

        /**
         * Lets an operator change the limit on every node, without a restart: {@link #syncFromDatabase(Duration)} every 5
         * seconds.
         */
        public Builder syncFromDatabase() {
            return syncFromDatabase(Duration.ofSeconds(5));
        }

        /**
         * Looks every {@code refreshEvery} for limits set with {@link io.github.khopland.varde.TopicAdmin#setRateLimit}. One
         * that is set for a topic takes the place of this limit there, until it is cleared. It applies at most
         * {@code refreshEvery} later, also to a worker that the old rate made wait for longer.
         *
         * <p>A {@link #shared()} limit is set by its own {@link #name}, which it needs then. Varde lists it as a topic that
         * has no tasks, so no topic may have the same name.
         */
        public Builder syncFromDatabase(Duration refreshEvery) {
            this.syncEvery = positive(refreshEvery, "refreshEvery");
            return this;
        }

        /** @throws IllegalStateException if the limit is known by its name in the database, and has none */
        public RateLimit build() {
            if (!isNamed() && (acrossNodes || (shared && syncEvery != null))) {
                throw new IllegalStateException("Give the rate limit a name(...). In the database it is known by that name, "
                    + "so another limit without one would be taken for the same");
            }
            return new RateLimit(this);
        }
    }
}
