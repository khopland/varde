package io.github.khopland.varde.resilience;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import javax.sql.DataSource;

import io.github.khopland.varde.extension.SpecResolver;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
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
 *     .acrossNodes()                                             // shared across the cluster in Postgres
 *     .topics(EmailHandler.class)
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
 * on one bucket, for example several topics that call the same API.
 *
 * <p>{@link #update(int, Duration)} changes the rate at runtime, on the node it is called on, for example from
 * a configuration change listener or an admin endpoint of your own.
 *
 * <p>By default buckets are held in memory on each node, so with N nodes the cluster runs up to N times the
 * rate. {@link Builder#acrossNodes()} shares the token bucket in Postgres ({@code varde.rate_limit_bucket}),
 * giving a true cluster-wide rate with burst credit and smooth pacing across active workers: idle nodes or
 * nodes that do not process the limited topic never consume or lock up tokens.
 */
public final class RateLimit implements TopicExtension {

    private static final Logger log = LoggerFactory.getLogger(RateLimit.class);
    private static final String SHARED = "";
    /** The longest period that fits in a {@code long} of nanoseconds (about 292 years). */
    private static final Duration MAX_PER = VardeAdmin.RateLimitOverride.MAX_PER;
    private static final Duration DB_ERROR_DEFER = Duration.ofSeconds(1);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final boolean shared;
    private final boolean acrossNodes;
    private final @Nullable Duration syncOverridesEvery;
    private final LocalBuckets localBuckets = new LocalBuckets();
    private final RateLimitStore store;
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private final LongAdder deferredCount = new LongAdder();
    private volatile Settings settings;
    private volatile Map<String, Settings> dbOverrides = Map.of();
    /** Malformed override rows already logged, so each is reported once and not at every sync. */
    private volatile Set<VardeAdmin.RateLimitOverride> skippedOverrides = Set.of();
    private final ReentrantLock overrideSyncLock = new ReentrantLock();
    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable ExtensionContext context;
    private volatile @Nullable DataSource dataSource;
    private volatile Instant nextOverrideSync = Instant.MIN;

    private RateLimit(Builder builder) {
        this.name = builder.name;
        this.appliesTo = builder.appliesTo;
        this.settings = new Settings(builder.permits, builder.per, builder.burst);
        this.shared = builder.shared;
        this.acrossNodes = builder.acrossNodes;
        this.syncOverridesEvery = builder.syncOverridesEvery;
        this.store = acrossNodes ? new DatabaseBuckets() : localBuckets;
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
        this.context = context;
        this.clock = context.clock();
        this.dataSource = acrossNodes ? Objects.requireNonNull(context.dataSource(), "dataSource") : null;
        this.nextOverrideSync = Instant.MIN;
        this.dbOverrides = Map.of();
        // Buckets made before start used the system clock; start them full on the engine clock
        store.reset();
    }

    @Override
    public void onClose() {
        this.context = null;
        this.dataSource = null;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        gatedTopics.add(topic);
        String key = shared ? SHARED : topic;
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                syncOverridesIfDue();
                ClaimPermit permit = untilNextOverrideSync(store.take(key, topic, maxTasks));
                if (permit instanceof ClaimPermit.Defer) {
                    deferredCount.increment();
                }
                return permit;
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                if (claimed < allowed) {
                    store.refund(key, topic, allowed - claimed, claimed == 0);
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
        Settings current = settings;
        apply(new Settings(permits, per, current.burstSet() ? current.burst() : 0));
    }

    /** Like {@link #update(int, Duration)}, also setting the burst. */
    public void update(int permits, Duration per, int burst) {
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1");
        }
        apply(new Settings(permits, per, burst));
    }

    /** Tasks allowed per {@link #per()}, across the cluster with {@link Builder#acrossNodes()}. */
    public int permits() {
        return settings.permits();
    }

    /** The period {@link #permits()} applies to. */
    public Duration per() {
        return settings.per();
    }

    /** Most tasks that may start at once after an idle period. */
    public int burst() {
        return settings.burst();
    }

    /** True when this rate limit shares its token buckets across nodes in Postgres. */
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

    private void apply(Settings next) {
        synchronized (this) {
            // Credit the time up to now at the old rate before switching
            store.creditElapsed();
            settings = next;
        }
        log.info("Rate limit '{}' changed to {}", name, next.describe());
        wake(gatedTopics);
    }

    private void wake(Collection<String> topics) {
        ExtensionContext ctx = context;
        if (ctx != null) {
            for (String topic : topics) {
                ctx.wakeTopic(topic);
            }
        }
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(Class<? extends TopicSpec<?>> topic) {
        return available(SpecResolver.topicName(topic));
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(String topic) {
        String key = shared ? SHARED : Objects.requireNonNull(topic, "topic");
        return store.available(key);
    }

    /** Returns true if a persisted DB override is currently active for {@code topic} (or this shared limit's name). */
    public boolean hasOverride(Class<? extends TopicSpec<?>> topic) {
        return hasOverride(SpecResolver.topicName(topic));
    }

    /** Returns true if a persisted DB override is currently active for {@code topic} (or this shared limit's name). */
    public boolean hasOverride(String topic) {
        String lookup = shared ? name : Objects.requireNonNull(topic, "topic");
        return dbOverrides.containsKey(lookup);
    }

    /** Forces an immediate reload of DB overrides when {@link Builder#syncFromDatabase()} is enabled. */
    public void refreshOverrides() {
        syncOverrides(true);
    }

    @Override
    public Map<String, String> diagnostics() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("rate", settings.describe());
        if (acrossNodes) {
            out.put("mode", "cluster-wide (postgres)");
        }
        if (syncOverridesEvery != null) {
            out.put("dbOverrides", dbOverrides.isEmpty() ? "none" : dbOverrides.size() + " active");
        }
        for (String key : store.keys()) {
            int cap = (int) Math.floor(capacity(key));
            int avail = store.available(key);
            Settings override = dbOverrides.get(key.isEmpty() ? name : key);
            out.put(key.isEmpty() ? "shared" : key, override == null
                ? String.format(Locale.ROOT, "%d/%d tokens", avail, cap)
                : String.format(Locale.ROOT, "%d/%d tokens (override: %s)", avail, cap, override.describe()));
        }
        return out;
    }

    private String dbBucketKey(String key) {
        return key.isEmpty() ? name : name + ":" + key;
    }

    private void syncOverridesIfDue() {
        syncOverrides(false);
    }

    private void syncOverrides(boolean force) {
        Duration every = syncOverridesEvery;
        ExtensionContext ctx = context;
        if (every == null || ctx == null) {
            return;
        }
        if (!force) {
            if (clock.instant().isBefore(nextOverrideSync) || !overrideSyncLock.tryLock()) {
                return;
            }
            if (clock.instant().isBefore(nextOverrideSync)) {
                // Another worker finished a sync between the two checks
                overrideSyncLock.unlock();
                return;
            }
        } else {
            overrideSyncLock.lock();
        }
        try {
            Map<String, Settings> loaded = new LinkedHashMap<>();
            Set<VardeAdmin.RateLimitOverride> skipped = new HashSet<>();
            for (VardeAdmin.RateLimitOverride o : ctx.admin().cluster().rateLimits()) {
                try {
                    loaded.put(o.topic(), new Settings(o.permits(), o.per(), o.burst()));
                } catch (RuntimeException e) {
                    // One bad row must not keep the other topics on their old limits
                    skipped.add(o);
                    if (!skippedOverrides.contains(o)) {
                        log.warn("Rate limit '{}' ignores the malformed DB override for topic '{}': {}",
                            name, o.topic(), e.toString());
                    }
                }
            }
            skippedOverrides = Set.copyOf(skipped);
            Map<String, Settings> next = Map.copyOf(loaded);
            if (!next.equals(dbOverrides)) {
                synchronized (this) {
                    store.creditElapsed();
                    dbOverrides = next;
                }
                log.info("Rate limit '{}' synced {} DB override(s)", name, next.size());
                wake(gatedTopics);
            }
        } catch (RuntimeException e) {
            log.warn("Rate limit '{}' could not sync DB overrides: {}", name, e.toString());
        } finally {
            nextOverrideSync = clock.instant().plus(every);
            overrideSyncLock.unlock();
        }
    }

    /**
     * With {@link Builder#syncFromDatabase()}, wakes a deferred worker no later than the next override sync: an
     * override set meanwhile, on any node, then applies within one sync interval even when the old rate made the
     * worker wait far longer for its next token.
     */
    private static final Duration MIN_DEFER = Duration.ofMillis(1);

    private ClaimGate.ClaimPermit untilNextOverrideSync(ClaimGate.ClaimPermit permit) {
        if (syncOverridesEvery == null || !(permit instanceof ClaimGate.ClaimPermit.Defer(Duration delay))) {
            return permit;
        }
        Duration untilSync = Duration.between(clock.instant(), nextOverrideSync);
        if (untilSync.compareTo(delay) >= 0) {
            return permit;
        }
        return ClaimGate.ClaimPermit.defer(untilSync.compareTo(MIN_DEFER) < 0 ? MIN_DEFER : untilSync);
    }

    private Settings effectiveSettings(String key) {
        String lookup = key.isEmpty() ? name : key;
        Settings override = dbOverrides.get(lookup);
        return override != null ? override : settings;
    }

    /** Effective refill rate in tokens per nanosecond (local in-memory bucket). */
    private double rate(String key) {
        return effectiveSettings(key).tokensPerNano();
    }

    /** Effective bucket capacity (burst). */
    private double capacity(String key) {
        return effectiveSettings(key).burst();
    }

    Bucket bucket(String key) {
        return localBuckets.bucket(key);
    }

    /** The configured rate; {@code burst} 0 on input means "follow permits". */
    private record Settings(int permits, Duration per, int burst, boolean burstSet) {

        Settings(int permits, Duration per, int burst) {
            this(checkPermits(permits), checkPer(per), burst > 0 ? burst : permits, burst > 0);
        }

        double tokensPerNano() {
            return permits / (double) per.toNanos();
        }

        double tokensPerSec() {
            return permits * 1_000_000_000.0 / per.toNanos();
        }

        String describe() {
            return permits + " per " + format(per) + ", burst " + burst;
        }

        private static String format(Duration d) {
            long ms = d.toMillis();
            if (d.toNanos() % 1_000_000L != 0) {
                return d.toString();
            }
            if (ms % 3_600_000L == 0) {
                return ms / 3_600_000L + "h";
            }
            if (ms % 60_000L == 0) {
                return ms / 60_000L + "m";
            }
            return ms % 1_000L == 0 ? ms / 1_000L + "s" : ms + "ms";
        }
    }

    private static int checkPermits(int permits) {
        if (permits < 1) {
            throw new IllegalArgumentException("permits must be >= 1");
        }
        return permits;
    }

    private static Duration checkPer(Duration per) {
        Objects.requireNonNull(per, "per");
        if (per.isNegative() || per.isZero()) {
            throw new IllegalArgumentException("per must be > 0");
        }
        if (per.compareTo(MAX_PER) > 0) {
            throw new IllegalArgumentException("per must be at most " + MAX_PER);
        }
        return per;
    }

    /** Buckets in memory on this node. */
    private final class LocalBuckets implements RateLimitStore {
        private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

        Bucket bucket(String key) {
            return buckets.computeIfAbsent(key, k -> new Bucket(k, clock.instant()));
        }

        @Override
        public ClaimGate.ClaimPermit take(String key, String topic, int maxTasks) {
            return bucket(key).take(topic, maxTasks);
        }

        @Override
        public void refund(String key, String topic, int unused, boolean claimedNothing) {
            wake(bucket(key).refund(topic, unused, claimedNothing));
        }

        @Override
        public int available(String key) {
            // A bucket exists once a worker has claimed through it; until then it would be full
            Bucket bucket = buckets.get(key);
            return bucket != null ? bucket.available() : (int) Math.floor(capacity(key));
        }

        @Override
        public List<String> keys() {
            return buckets.keySet().stream().sorted().toList();
        }

        @Override
        public void creditElapsed() {
            for (Bucket bucket : buckets.values()) {
                bucket.available();
            }
        }

        @Override
        public void reset() {
            buckets.clear();
        }
    }

    /**
     * Buckets in {@code varde.rate_limit_bucket}, shared by every node. Before start, with no database yet, claims
     * take from {@link #localBuckets}. A database error defers the claim rather than letting it through unlimited.
     */
    private final class DatabaseBuckets implements RateLimitStore {
        private final Set<String> keys = ConcurrentHashMap.newKeySet();

        @Override
        public ClaimGate.ClaimPermit take(String key, String topic, int maxTasks) {
            DataSource ds = dataSource;
            ExtensionContext ctx = context;
            if (ds == null || ctx == null) {
                return localBuckets.take(key, topic, maxTasks);
            }
            keys.add(key);
            Settings eff = effectiveSettings(key);
            long offsetUs = DatabaseRateLimitBuckets.toMicros(ctx.clockOffset());
            try {
                return DatabaseRateLimitBuckets.take(
                    ds, dbBucketKey(key), eff.burst(), eff.tokensPerSec(), maxTasks, offsetUs);
            } catch (SQLException e) {
                log.warn("Rate limit '{}' failed to take tokens from Postgres for '{}', deferring: {}",
                    name, dbBucketKey(key), e.getMessage());
                return ClaimGate.ClaimPermit.defer(DB_ERROR_DEFER);
            }
        }

        @Override
        public void refund(String key, String topic, int unused, boolean claimedNothing) {
            DataSource ds = dataSource;
            ExtensionContext ctx = context;
            if (ds == null || ctx == null) {
                return;
            }
            Settings eff = effectiveSettings(key);
            long offsetUs = DatabaseRateLimitBuckets.toMicros(ctx.clockOffset());
            try {
                DatabaseRateLimitBuckets.refund(
                    ds, dbBucketKey(key), eff.burst(), eff.tokensPerSec(), unused, offsetUs);
            } catch (SQLException e) {
                log.warn("Rate limit '{}' failed to refund {} unused token(s) to Postgres for '{}': {}",
                    name, unused, dbBucketKey(key), e.getMessage());
                return;
            }
            if (shared) {
                for (String gated : gatedTopics) {
                    if (!claimedNothing || !gated.equals(topic)) {
                        ctx.announceReady(gated);
                    }
                }
            } else if (!claimedNothing) {
                ctx.announceReady(topic);
            }
        }

        @Override
        public int available(String key) {
            DataSource ds = dataSource;
            ExtensionContext ctx = context;
            Settings eff = effectiveSettings(key);
            if (ds == null || ctx == null) {
                return eff.burst();
            }
            long offsetUs = DatabaseRateLimitBuckets.toMicros(ctx.clockOffset());
            try {
                return DatabaseRateLimitBuckets.peek(
                    ds, dbBucketKey(key), eff.burst(), eff.tokensPerSec(), offsetUs);
            } catch (SQLException e) {
                log.warn("Rate limit '{}' failed to read bucket '{}' from Postgres: {}",
                    name, dbBucketKey(key), e.getMessage());
                return 0;
            }
        }

        @Override
        public List<String> keys() {
            return keys.stream().sorted().toList();
        }

        @Override
        public void creditElapsed() {
            localBuckets.creditElapsed();
        }

        @Override
        public void reset() {
            localBuckets.reset();
            keys.clear();
        }
    }

    final class Bucket {
        private final String key;
        private double tokens;
        private Instant refilledAt;
        /** Topics with a worker sleeping on this bucket; only a shared bucket can hold more than one. */
        private final Set<String> waiting = new HashSet<>();

        Bucket(String key, Instant now) {
            this.key = key;
            this.tokens = capacity(key);
            this.refilledAt = now;
        }

        synchronized ClaimGate.ClaimPermit take(String topic, int maxTasks) {
            refill();
            if (tokens < 1.0) {
                waiting.add(topic);
                long nanos = (long) Math.ceil((1.0 - tokens) / rate(key));
                return ClaimGate.ClaimPermit.defer(Duration.ofNanos(Math.max(1_000_000L, nanos)));
            }
            int granted = (int) Math.min(maxTasks, Math.floor(tokens));
            tokens -= granted;
            return ClaimGate.ClaimPermit.allow(granted);
        }

        /**
         * Puts tokens back and returns the topics to wake: their workers sleep until the next token is due, which may
         * be long after these came back. A topic that claimed nothing has no work for its other workers either, so it
         * is left out; waking it would only start the same empty claim again.
         */
        synchronized Set<String> refund(String topic, int unused, boolean claimedNothing) {
            refill();
            tokens = Math.min(capacity(key), tokens + unused);
            if (claimedNothing) {
                waiting.remove(topic);
            }
            if (waiting.isEmpty()) {
                return Set.of();
            }
            Set<String> wake = Set.copyOf(waiting);
            waiting.clear();
            return wake;
        }

        /** The topics deferred since the last refund, which a refund wakes. */
        synchronized Set<String> waiting() {
            return Set.copyOf(waiting);
        }

        synchronized int available() {
            refill();
            return (int) Math.floor(tokens);
        }

        /** Caller holds the monitor. A smaller share (a node joined) caps what is already in the bucket. */
        private void refill() {
            Instant now = clock.instant();
            long elapsed = Duration.between(refilledAt, now).toNanos();
            if (elapsed > 0) {
                tokens += elapsed * rate(key);
                refilledAt = now;
            }
            tokens = Math.min(capacity(key), tokens);
        }
    }

    public static final class Builder {
        private final int permits;
        private final Duration per;
        private String name = "rate-limit";
        private BiPredicate<String, TopicOptions> appliesTo = (topic, options) -> true;
        private int burst;
        private boolean shared;
        private boolean acrossNodes;
        private @Nullable Duration syncOverridesEvery;

        private Builder(int permits, Duration per) {
            this.permits = checkPermits(permits);
            this.per = checkPer(per);
        }

        /** Name in logs and diagnostics (default {@code rate-limit}); give each instance its own. */
        public Builder name(String name) {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
            this.name = name;
            return this;
        }

        /** Only these topics are limited (default: every topic this node processes). */
        @SafeVarargs
        public final Builder topics(Class<? extends TopicSpec<?>>... topics) {
            Objects.requireNonNull(topics, "topics");
            String[] names = new String[topics.length];
            for (int i = 0; i < topics.length; i++) {
                names[i] = SpecResolver.topicName(Objects.requireNonNull(topics[i], "topic"));
            }
            return topicNames(names);
        }

        /** Only these topic names are limited (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            return appliesTo(TopicSelection.ofNames(topicNames));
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

        /**
         * Makes the limit cluster-wide by storing the shared continuous-refill token bucket in Postgres
         * ({@code varde.rate_limit_bucket}). Active workers across all nodes draw from the same burst credit
         * and refill rate, so idle nodes or nodes not processing this topic never waste permits.
         */
        public Builder acrossNodes() {
            this.acrossNodes = true;
            return this;
        }

        /**
         * Syncs live per-topic rate-limit overrides from {@code varde.topic.rate_limit} every
         * 5 seconds via {@link io.github.khopland.varde.ClusterAdmin#rateLimits()}. Overrides set via
         * {@link io.github.khopland.varde.TopicAdmin#setRateLimit} take effect across all nodes without restarts;
         * clearing an override reverts to this builder's defaults. Setting or clearing one wakes the topic's deferred
         * workers on every node, and a deferred worker never sleeps past the next sync, so a change applies within one
         * sync interval even under a very slow old rate.
         */
        public Builder syncFromDatabase() {
            return syncFromDatabase(Duration.ofSeconds(5));
        }

        /** Like {@link #syncFromDatabase()}, polling {@code varde.topic.rate_limit} every {@code refreshEvery}. */
        public Builder syncFromDatabase(Duration refreshEvery) {
            Objects.requireNonNull(refreshEvery, "refreshEvery");
            if (refreshEvery.isNegative() || refreshEvery.isZero()) {
                throw new IllegalArgumentException("refreshEvery must be > 0");
            }
            this.syncOverridesEvery = refreshEvery;
            return this;
        }

        public RateLimit build() {
            return new RateLimit(this);
        }
    }
}
