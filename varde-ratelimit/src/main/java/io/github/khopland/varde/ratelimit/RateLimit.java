package io.github.khopland.varde.ratelimit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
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
 *     .topics(EMAILS)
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
 * <p>Buckets are kept in Postgres ({@code varde.rate_limit_bucket}), so all nodes together share one rate and one burst.
 * Nodes that don't process a topic take nothing from its bucket. Each claim costs a statement on
 * {@code varde.rate_limit_bucket}, and another if it got fewer tasks than it asked for. They don't wait for the disk, so a
 * few tokens may be spent twice after a crash of Postgres.
 *
 * <p>By default every topic it applies to has a bucket of its own; {@link Builder#shared()} puts them all
 * on one bucket, for example several topics that call the same API, and needs a {@link Builder#name} so another shared limit
 * doesn't use the same bucket.
 *
 * <p>{@link #update(int, Duration)} changes the rate at runtime on the node it is called on, and
 * {@link Builder#syncFromDatabase()} lets an operator change it on every node.
 */
public final class RateLimit implements TopicExtension {

    /** The key of the bucket that all topics share. */
    static final String SHARED = "";

    private static final String DELETE_TOPIC_BUCKETS =
        ExtensionJdbc.loadSqlResource(RateLimit.class, "sql/delete_topic_buckets.sql");
    private static final String DELETE_TOPIC_OVERRIDE =
        ExtensionJdbc.loadSqlResource(RateLimit.class, "sql/delete_topic_override.sql");

    private static final Logger log = LoggerFactory.getLogger(RateLimit.class);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final boolean shared;
    private final @Nullable Duration syncEvery;
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private final LongAdder deferredCount = new LongAdder();
    private volatile Rate rate;
    private volatile @Nullable PostgresBuckets buckets;
    private volatile @Nullable RateOverrides overrides;
    private volatile @Nullable ExtensionContext context;

    private RateLimit(Builder builder) {
        this.name = builder.name != null ? builder.name : "rate-limit";
        this.appliesTo = builder.appliesTo;
        this.rate = builder.rate;
        this.shared = builder.shared;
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

    @Override
    public void onStart(ExtensionContext context) {
        overrides = syncEvery != null
            ? new RateOverrides(name, syncEvery, RateLimitAdmin.wrapped(context.dataSource()), context.clock(), this::change) : null;
        buckets = new PostgresBuckets(name, context, this::rateOf);
        this.context = context;
    }

    @Override
    public void onTopicDeleted(Connection conn, String topic) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(DELETE_TOPIC_BUCKETS)) {
            for (int i = 1; i <= 4; i++) {
                ps.setString(i, topic);
            }
            ps.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(DELETE_TOPIC_OVERRIDE)) {
            ps.setString(1, topic);
            ps.executeUpdate();
        }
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
                PostgresBuckets active = buckets;
                ClaimPermit permit = active != null
                    ? active.take(key, topic, maxTasks) : ClaimPermit.defer(Duration.ofSeconds(1));
                if (permit instanceof ClaimPermit.Defer) {
                    deferredCount.increment();
                }
                return synced != null ? synced.untilDue(permit) : permit;
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                PostgresBuckets active = buckets;
                if (claimed < allowed && active != null) {
                    wake(active.refund(key, topic, allowed - claimed, claimed == 0));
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
     * {@link RateLimitAdmin#set}.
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
            PostgresBuckets active = buckets;
            if (active != null) {
                active.fill();
            }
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

    /** Tasks allowed per {@link #per()} across the cluster. */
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
    public int available(TopicRef<?> topic) {
        return available(Objects.requireNonNull(topic, "topic").name());
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(String topic) {
        Objects.requireNonNull(topic, "topic");
        String key = shared ? SHARED : topic;
        PostgresBuckets active = buckets;
        return active != null ? active.available(key) : rateOf(key).burst();
    }

    /** Whether an operator has set another limit for {@code topic} (or for this shared limit) in the database. */
    public boolean hasOverride(TopicRef<?> topic) {
        return hasOverride(Objects.requireNonNull(topic, "topic").name());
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
        RateOverrides synced = overrides;
        if (synced != null) {
            out.put("dbOverrides", synced.size() == 0 ? "none" : synced.size() + " active");
        }
        PostgresBuckets active = buckets;
        if (active != null) {
            for (String key : active.keys()) {
                Rate override = override(key);
                Integer estimated = active.estimatedAvailable(key);
                String tokens = active.isFailing() ? "unknown (database unreachable)"
                    : estimated == null ? "unknown"
                    : "~" + estimated + "/" + rateOf(key).burst() + " tokens";
                out.put(key.equals(SHARED) ? "shared" : key,
                    tokens + (override == null ? "" : " (override: " + override.describe() + ")"));
            }
        }
        return out;
    }

    public static final class Builder {
        private @Nullable String name;
        private BiPredicate<String, TopicOptions> appliesTo = (_, _) -> true;
        private Rate rate;
        private boolean shared;
        private @Nullable Duration syncEvery;

        private Builder(Rate rate) {
            this.rate = rate;
        }

        /**
         * The name in logs, metrics and diagnostics (default: {@code rate-limit}). Give each a name of its own when
         * there are several.
         */
        public Builder name(String name) {
            if (Objects.requireNonNull(name, "name").isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Applies only to these topics (default: every topic this node processes). */
        public Builder topics(TopicRef<?>... topics) {
            String[] names = new String[Objects.requireNonNull(topics, "topics").length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = Objects.requireNonNull(topics[i], "topic").name();
            }
            return topicNames(names);
        }

        /** Applies only to the topics with these names (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            Set<String> names = Arrays.stream(Objects.requireNonNull(topicNames, "topicNames"))
                .map(topic -> Objects.requireNonNull(topic, "topic")).collect(Collectors.toUnmodifiableSet());
            if (names.isEmpty()) {
                throw new IllegalArgumentException("topics must not be empty");
            }
            if (names.stream().anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("topic names must not be blank");
            }
            return appliesTo((topic, _) -> names.contains(topic));
        }

        /** Applies only to topics that match this predicate. */
        public Builder appliesTo(BiPredicate<String, TopicOptions> appliesTo) {
            this.appliesTo = Objects.requireNonNull(appliesTo, "appliesTo");
            return this;
        }

        /** Most tasks that may start at once after an idle period (default: {@code permits}). */
        public Builder burst(int burst) {
            this.rate = Rate.of(rate.permits(), rate.per(), burst);
            return this;
        }

        /** One bucket for every topic it applies to, instead of one per topic. Needs a {@link #name}. */
        public Builder shared() {
            this.shared = true;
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
         * Looks every {@code refreshEvery} for limits set with {@link RateLimitAdmin#set}. One
         * that is set for a topic takes the place of this limit there, until it is cleared. It applies at most
         * {@code refreshEvery} later, also to a worker that the old rate made wait for longer.
         *
         * <p>A {@link #shared()} limit is set by its own {@link #name}, which it needs then.
         */
        public Builder syncFromDatabase(Duration refreshEvery) {
            this.syncEvery = Rate.positive(refreshEvery, "refreshEvery");
            return this;
        }

        /** @throws IllegalStateException if the limit is {@link #shared()} and has no {@link #name} */
        public RateLimit build() {
            if (name == null && shared) {
                throw new IllegalStateException("Give the shared rate limit a name(...). In the database it is known by that name, "
                    + "so another shared limit without one would be taken for the same");
            }
            return new RateLimit(this);
        }
    }
}
