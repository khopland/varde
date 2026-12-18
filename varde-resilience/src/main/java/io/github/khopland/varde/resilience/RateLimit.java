package io.github.khopland.varde.resilience;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;

import io.github.khopland.varde.SpecResolver;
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
 * Limits how many tasks per unit of time a topic starts on this node: a token bucket in front of the
 * claim, so tasks over the rate stay queued in Postgres instead of being claimed and held.
 *
 * <pre>{@code
 * RateLimit limit = RateLimit.builder(100, Duration.ofSeconds(1)) // 100 tasks a second...
 *     .burst(20)                                                 // ...at most 20 at once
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
 * <p>Buckets are held in memory on each node. By default the limit is per node: with N nodes the cluster
 * runs up to N times the rate. {@link Builder#acrossNodes()} makes it a cluster-wide limit: each node takes
 * {@code 1/N} of the rate and burst, where N is the number of live nodes in {@code varde.node}, counted again
 * every few seconds, so the share grows and shrinks as nodes start and stop. That costs one small query per
 * recount and no writes. Push-only nodes are not counted (they do not register), but every processing node
 * is, so if only some nodes process the limited topics (see {@code includeTopics}), the cluster runs
 * below the rate. Tokens one node leaves unused are not available to the others.
 */
public final class RateLimit implements TopicExtension {

    private static final Logger log = LoggerFactory.getLogger(RateLimit.class);
    private static final String SHARED = "";
    /** The longest period that fits in a {@code long} of nanoseconds (about 292 years). */
    private static final Duration MAX_PER = Duration.ofNanos(Long.MAX_VALUE);

    private final String name;
    private final BiPredicate<String, TopicOptions> appliesTo;
    private final boolean shared;
    private final @Nullable Duration recountEvery;
    private final @Nullable Duration syncOverridesEvery;
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final Set<String> gatedTopics = ConcurrentHashMap.newKeySet();
    private volatile Settings settings;
    private volatile Map<String, Settings> dbOverrides = Map.of();
    /** Malformed override rows already logged, so each is reported once and not at every sync. */
    private volatile Set<VardeAdmin.RateLimitOverride> skippedOverrides = Set.of();
    private final AtomicBoolean recounting = new AtomicBoolean();
    private final ReentrantLock overrideSyncLock = new ReentrantLock();
    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable ExtensionContext context;
    private volatile int liveNodes = 1;
    private volatile Instant nextRecount = Instant.MIN;
    private volatile Instant nextOverrideSync = Instant.MIN;

    private RateLimit(Builder builder) {
        this.name = builder.name;
        this.appliesTo = builder.appliesTo;
        this.settings = new Settings(builder.permits, builder.per, builder.burst);
        this.shared = builder.shared;
        this.recountEvery = builder.recountEvery;
        this.syncOverridesEvery = builder.syncOverridesEvery;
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
        this.liveNodes = 1;
        this.nextRecount = Instant.MIN;
        this.nextOverrideSync = Instant.MIN;
        this.dbOverrides = Map.of();
        // Buckets made before start used the system clock; start them full on the engine clock
        buckets.clear();
    }

    @Override
    public void onClose() {
        this.context = null;
    }

    @Override
    public ClaimGate claimGate(String topic, TopicOptions options) {
        gatedTopics.add(topic);
        String key = shared ? SHARED : topic;
        return new ClaimGate() {
            @Override
            public ClaimPermit beforeClaim(int maxTasks) {
                recountIfDue();
                syncOverridesIfDue();
                return untilNextOverrideSync(bucket(key).take(topic, maxTasks));
            }

            @Override
            public void afterClaim(int allowed, int claimed) {
                if (claimed < allowed) {
                    wake(bucket(key).refund(topic, allowed - claimed, claimed == 0));
                }
            }
        };
    }

    /**
     * Changes the rate on this node, keeping an explicit {@link Builder#burst}; without one the burst follows
     * {@code permits}. It takes effect at the next claim: tokens earned so far count at the old rate, the
     * bucket is cut to a smaller burst, and the limited topics are woken so a worker waiting under the old
     * rate claims under the new one at once. Other nodes are not told: call it on each node (for example
     * from your configuration's change listener), or the cluster runs at a mix of old and new rates.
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

    /** Most tasks that may start at once after an idle period, before any split across nodes. */
    public int burst() {
        return settings.burst();
    }

    private void apply(Settings next) {
        synchronized (this) {
            // Credit the time up to now at the old rate before switching
            for (Bucket bucket : buckets.values()) {
                bucket.available();
            }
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

    /** Live nodes the rate is split across: always 1 unless {@link Builder#acrossNodes()} is set. */
    public int liveNodes() {
        return liveNodes;
    }

    /** Whole tokens available now in {@code topic}'s bucket (or the shared bucket). */
    public int available(String topic) {
        String key = shared ? SHARED : Objects.requireNonNull(topic, "topic");
        // A bucket exists once a worker has claimed through it; until then it would be full
        Bucket bucket = buckets.get(key);
        return bucket != null ? bucket.available() : (int) Math.floor(capacity(key));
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
        if (recountEvery != null) {
            out.put("nodes", liveNodes + " live; this node takes 1/" + liveNodes + " of the rate");
        }
        if (syncOverridesEvery != null) {
            out.put("dbOverrides", dbOverrides.isEmpty() ? "none" : dbOverrides.size() + " active");
        }
        buckets.entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .forEach(e -> {
                int cap = (int) Math.floor(capacity(e.getKey()));
                String label = e.getKey().isEmpty() ? "shared" : e.getKey();
                Settings override = dbOverrides.get(e.getKey().isEmpty() ? name : e.getKey());
                String value = override == null
                    ? String.format(Locale.ROOT, "%d/%d tokens", e.getValue().available(), cap)
                    : String.format(Locale.ROOT, "%d/%d tokens (override: %s)",
                        e.getValue().available(), cap, override.describe());
                out.put(label, value);
            });
        return out;
    }

    /** Counts the live nodes again when {@link Builder#acrossNodes(Duration)}'s interval has passed. One caller queries; others go on with the last count. */
    private void recountIfDue() {
        Duration every = recountEvery;
        ExtensionContext ctx = context;
        if (every == null || ctx == null) {
            return;
        }
        if (clock.instant().isBefore(nextRecount) || !recounting.compareAndSet(false, true)) {
            return;
        }
        if (clock.instant().isBefore(nextRecount)) {
            // Another worker finished a count between the two checks
            recounting.set(false);
            return;
        }
        try {
            int alive = 0;
            for (VardeAdmin.NodeInfo node : ctx.admin().nodes()) {
                if (node.alive()) {
                    alive++;
                }
            }
            int previous = liveNodes;
            liveNodes = Math.max(1, alive);
            if (previous != liveNodes) {
                log.debug("Rate limit '{}' now split across {} live node(s)", name, liveNodes);
            }
        } catch (RuntimeException e) {
            log.warn("Rate limit '{}' could not count live nodes, keeping {}: {}", name, liveNodes, e.toString());
        } finally {
            // From the end of the query: a slow count must not leave the next one already due
            nextRecount = clock.instant().plus(every);
            recounting.set(false);
        }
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
            for (VardeAdmin.RateLimitOverride o : ctx.admin().rateLimits()) {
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
                    for (Bucket bucket : buckets.values()) {
                        bucket.available();
                    }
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

    /** This node's refill rate: the whole rate, or its share of it. */
    private double rate(String key) {
        return effectiveSettings(key).tokensPerNano() / liveNodes;
    }

    /** This node's bucket size: the whole burst, or its share of it (at least one task). */
    private double capacity(String key) {
        return Math.max(1.0, effectiveSettings(key).burst() / (double) liveNodes);
    }

    private Bucket bucket(String key) {
        return buckets.computeIfAbsent(key, k -> new Bucket(k, clock.instant()));
    }

    /** The configured rate; {@code burst} 0 on input means "follow permits". */
    private record Settings(int permits, Duration per, int burst, boolean burstSet) {

        Settings(int permits, Duration per, int burst) {
            this(checkPermits(permits), checkPer(per), burst > 0 ? burst : permits, burst > 0);
        }

        double tokensPerNano() {
            return permits / (double) per.toNanos();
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

    private final class Bucket {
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
        private @Nullable Duration recountEvery;
        private @Nullable Duration syncOverridesEvery;

        private Builder(int permits, Duration per) {
            this.permits = checkPermits(permits);
            this.per = checkPer(per);
        }

        /** Name in logs and diagnostics (default {@code rate-limit}); give each instance its own. */
        public Builder name(String name) {
            this.name = Objects.requireNonNull(name, "name");
            return this;
        }

        /** Only these topics are limited (default: every topic this node processes). */
        @SafeVarargs
        public final Builder topics(Class<? extends TopicSpec<?>>... topics) {
            Set<String> names = new HashSet<>();
            for (Class<? extends TopicSpec<?>> topic : topics) {
                names.add(SpecResolver.topicName(Objects.requireNonNull(topic, "topic")));
            }
            return appliesTo((topic, options) -> names.contains(topic));
        }

        /** Only these topic names are limited (default: every topic this node processes). */
        public Builder topicNames(String... topicNames) {
            Set<String> names = new HashSet<>();
            for (String topic : topicNames) {
                names.add(Objects.requireNonNull(topic, "topic"));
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

        /**
         * Makes the limit cluster-wide: each node takes an equal share of the rate and burst, split across the
         * live processing nodes, which it counts every 5 seconds. See the class docs for the caveats.
         */
        public Builder acrossNodes() {
            return acrossNodes(Duration.ofSeconds(5));
        }

        /** Like {@link #acrossNodes()}, counting the live nodes every {@code recountEvery}. */
        public Builder acrossNodes(Duration recountEvery) {
            Objects.requireNonNull(recountEvery, "recountEvery");
            if (recountEvery.isNegative() || recountEvery.isZero()) {
                throw new IllegalArgumentException("recountEvery must be > 0");
            }
            this.recountEvery = recountEvery;
            return this;
        }

        /**
         * Syncs live per-topic (or shared-name) rate-limit overrides from {@code varde.topic_rate_limit} every
         * 5 seconds via {@link VardeAdmin#rateLimits()}. Overrides set via {@link VardeAdmin#setRateLimit} take
         * effect across all nodes without restarts; clearing an override reverts to this builder's defaults. Setting
         * or clearing one wakes the topic's deferred workers on every node, and a deferred worker never sleeps past
         * the next sync, so a change applies within one sync interval even under a very slow old rate.
         */
        public Builder syncFromDatabase() {
            return syncFromDatabase(Duration.ofSeconds(5));
        }

        /** Like {@link #syncFromDatabase()}, polling {@code varde.topic_rate_limit} every {@code refreshEvery}. */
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
