package io.github.khopland.varde.feed;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.feed.source.AckSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Durable feed reader for {@link Varde}.
 *
 * <p>Implements {@code Consumer<Varde.Builder>} for one-line registration and starts automatically
 * with {@link Varde#start()} (unless {@link Builder#autoStart(boolean) autoStart(false)} is set):
 * <pre>{@code
 * VardeFeeds feeds = VardeFeeds.of(
 *     Feed.of("releases", WebFeeds.atom("https://example.com/releases.atom"))
 *         .filter(item -> item.title() != null)
 *         .to(RELEASES, FeedItem::id, FeedItem::title));
 *
 * Varde varde = Varde.builder(dataSource)
 *     .configure(feeds)
 *     .topic(RELEASES, TopicOptions.defaults(), handler)
 *     .build();
 * varde.start();
 * }</pre>
 */
public final class VardeFeeds implements Consumer<Varde.Builder>, AutoCloseable {

    /** Header attached to every task enqueued by a bounded range replay. */
    public static final String REPLAY_HEADER = "varde-feed-replay";

    static final String REPLAY_LANE_PREFIX = "~replay/";
    static final Duration DEFAULT_KEEPER_INTERVAL = Duration.ofMinutes(1);
    private static final RetryPolicy FEED_RETRY = RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5))
        .forever()
        .notCounting(FeedChangedException.class);

    private static final Logger log = LoggerFactory.getLogger(VardeFeeds.class);

    private final Map<String, Feed<?>> feeds;
    private final boolean autoStart;
    private final boolean migrateSchema;

    private final AtomicBoolean sourcesOpened = new AtomicBoolean();
    private final AtomicBoolean migrated = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private final FeedPoller poller;
    private final FeedPartitionKeeper keeper;

    private volatile @Nullable Varde varde;
    private volatile @Nullable DataSource wrappedDataSource;
    private volatile @Nullable FeedStore store;
    private volatile InstantSource clock = InstantSource.system();

    private VardeFeeds(Builder builder) {
        this.feeds = Collections.unmodifiableMap(new LinkedHashMap<>(builder.feeds));
        this.autoStart = builder.autoStart;
        this.migrateSchema = builder.migrateSchema;
        this.poller = new FeedPoller(
            started::get, this::requireVarde, this::requireDataSource, this::requireStore, () -> this.clock);
        this.keeper = new FeedPartitionKeeper(
            this.feeds.values(), builder.keeperInterval, () -> !closed.get() && started.get(),
            this::requireVarde, this::requireStore, () -> this.clock);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeFeeds of(Feed<?>... feeds) {
        Builder b = builder();
        for (Feed<?> f : feeds) {
            b.feed(f);
        }
        return b.build();
    }

    public static VardeFeeds of(Collection<? extends Feed<?>> feeds) {
        Builder b = builder();
        for (Feed<?> f : feeds) {
            b.feed(f);
        }
        return b.build();
    }

    public List<Feed<?>> feeds() {
        return List.copyOf(feeds.values());
    }

    /** True once feeds have started (automatically via {@link Varde#start()} or explicitly via {@link #start()}). */
    public boolean isRunning() {
        return started.get() && !closed.get();
    }

    /**
     * Registers each feed's {@code feed.<name>} {@code SINGULAR} topic and lifecycle extension on
     * {@code builder}. Use via {@code Varde.builder(ds).configure(feeds)}.
     */
    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    /**
     * Registers each feed's {@code feed.<name>} {@code SINGULAR} topic and lifecycle extension on
     * {@code builder}. Call before {@link Varde.Builder#build()}.
     */
    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
        for (Feed<?> feed : feeds.values()) {
            TopicOptions options = TopicOptions.builder()
                .ordering(Ordering.SINGULAR)
                .batchSize(1)
                .concurrency(feed.concurrency())
                .retryPolicy(FEED_RETRY)
                .build();
            builder.topic(feed.topic(), options, task -> poller.handlePoll(feed, task));
        }
        builder.extension(new LifecycleExtension());
        return builder;
    }

    /**
     * Starts feed reading when {@link Builder#autoStart(boolean) autoStart(false)} was configured.
     * Safe to call multiple times (idempotent).
     */
    public void start() {
        Varde engine = this.varde;
        DataSource ds = this.wrappedDataSource;
        if (engine == null || ds == null) {
            throw new IllegalStateException(
                "VardeFeeds must be registered via Varde.builder(ds).configure(feeds) and varde.start() called first");
        }
        if (!started.compareAndSet(false, true)) {
            return;
        }
        closed.set(false);
        try {
            SqlSchema schema = SqlSchema.of(engine.schema());
            DataSource schemaDs = schema.wrap(ds);
            FeedStore created = new FeedStore(schemaDs, schema);
            this.store = created;
            if (migrateSchema && !migrated.get()) {
                FeedStore.migrate(schemaDs);
                migrated.set(true);
            }
            created.ensureFeeds(feeds.keySet(), clock.instant());
            openSourcesOnce();
        } catch (RuntimeException | Error e) {
            // Leave VardeFeeds startable again: a later start() retries from scratch.
            closeSourcesOnce();
            started.set(false);
            throw e;
        }
        // A source that can't list its partitions yet (broker down, endpoint unreachable) must not
        // stop the engine from starting: the keeper retries seeding every keeper interval.
        keeper.seedAllQuietly(false);
        keeper.start();
    }

    /**
     * Seeds poll tasks for all current partitions of all feeds immediately. Every feed is tried;
     * if any fails, the first failure is thrown with the others suppressed.
     */
    public void seedAllPartitions() {
        keeper.seedAllOrThrow();
    }

    // -------------------------------------------------------------------------
    // Operator actions
    // -------------------------------------------------------------------------

    /**
     * Pauses the whole feed, partitions found later included. Partitions keep their own pause
     * flags, so a later {@link #resume(String)} leaves the ones paused on their own paused.
     */
    public void pause(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, true, clock.instant());
    }

    /** Pauses one partition, whatever its feed does; undo with {@link #resume(String, String)}. */
    public void pause(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, true, clock.instant());
    }

    /**
     * Resumes the whole feed. Partitions paused on their own stay paused: resume them with
     * {@link #resume(String, String)}.
     */
    public void resume(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, false, clock.instant());
        keeper.seedFeedPartitions(feed, requireVarde(), requireStore(), clock.instant(), false);
        pollNow(feedName);
    }

    /** Resumes one partition. It is polled again only if its feed isn't paused as a whole. */
    public void resume(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, false, clock.instant());
        requireVarde().push(TaskDraft.builder(feed.topic(), partition).coalesce().build());
        pollNow(feedName, partition);
    }

    public void seek(String feedName, String partition, String cursorText) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        requireStore().seekPartition(feed.name(), partition, cursorText, "SEEK", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetToBeginning(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String beginning = FeedCursors.encodeBeginning(feed, partition);
        requireStore().seekPartition(feed.name(), partition, beginning, "RESET_BEGINNING", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetToLatest(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String latest = FeedCursors.encodeLatest(feed, partition);
        requireStore().seekPartition(feed.name(), partition, latest, "RESET_LATEST", clock.instant());
        wakePartition(feed, partition);
    }

    public void seekToTime(String feedName, String partition, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String cursor = FeedCursors.encodeAtTime(feed, partition, time);
        requireStore().seekPartition(feed.name(), partition, cursor, "SEEK_TIME", clock.instant());
        wakePartition(feed, partition);
    }

    /** Atomically moves every partition of {@code feedName} to {@code time} in a single transaction. */
    public void seekToTime(String feedName, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            seeks.add(new FeedStore.PartitionSeek(p, FeedCursors.encodeAtTime(feed, p, time)));
        }
        requireStore().seekAllPartitions(feed.name(), seeks, "SEEK_TIME_ALL", time.toString(), clock.instant());
        for (String p : partitions) {
            wakePartition(feed, p);
        }
    }

    /** Same as {@link #skipFailing(String, int) skipFailing(feedName, 1)}. */
    public void skipFailing(String feedName) {
        skipFailing(feedName, 1);
    }

    /**
     * Lets the next {@code count} deliveries of an acknowledged feed that fail to decode, filter or
     * route be {@linkplain AckSource#reject rejected} instead of halting their lane, and polls the
     * feed at once. Only deliveries that actually fail use up the allowance, so a healthy message
     * is never skipped; each skip is recorded in {@link #history}. For a cursor feed, move past an
     * entry with {@link #seek} instead.
     */
    public void skipFailing(String feedName, int count) {
        Feed<?> feed = requireFeed(feedName);
        if (!feed.acknowledged()) {
            throw new UnsupportedOperationException(
                "Feed '" + feed.name() + "' reads a cursor source; seek past the failing entry instead");
        }
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1, not " + count);
        }
        requireStore().addSkipFailing(feed.name(), count, clock.instant());
        pollNow(feedName);
    }

    public void pollNow(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireVarde().admin().runNow(VardeAdmin.Selector.builder(feed.topic()).limit(10_000).build());
    }

    public void pollNow(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Varde engine = requireVarde();
        int woke = engine.admin().runNow(VardeAdmin.Selector.builder(feed.topic()).identifier(partition).limit(100).build());
        if (woke == 0) {
            engine.push(TaskDraft.builder(feed.topic(), partition).coalesce().build());
        }
    }

    public String replay(String feedName, String partition, String fromCursor, String toCursor) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(fromCursor, "fromCursor");
        Objects.requireNonNull(toCursor, "toCursor");
        FeedCursors.validateReplayBounds(feed, partition, fromCursor, toCursor);
        String id = UUID.randomUUID().toString();
        requireStore().createReplay(id, feed.name(), partition, fromCursor, toCursor, clock.instant());
        requireVarde().push(TaskDraft.builder(feed.topic(), REPLAY_LANE_PREFIX + id).coalesce().build());
        return id;
    }

    public String replay(String feedName, String partition, Instant fromTime, Instant toTime) {
        Objects.requireNonNull(fromTime, "fromTime");
        Objects.requireNonNull(toTime, "toTime");
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String from = FeedCursors.encodeAtTime(feed, partition, fromTime);
        String to = FeedCursors.encodeAtTime(feed, partition, toTime);
        return replay(feedName, partition, from, to);
    }

    public boolean cancelReplay(String feedName, String replayId) {
        Feed<?> feed = requireFeed(feedName);
        Objects.requireNonNull(replayId, "replayId");
        return requireStore().cancelReplay(feed.name(), replayId, clock.instant());
    }

    public List<PartitionStatus> status(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        List<FeedStore.PartitionRow> rows = requireStore().listPartitions(feed.name());
        List<PartitionStatus> out = new ArrayList<>(rows.size());
        for (FeedStore.PartitionRow r : rows) {
            Long lag = FeedCursors.computeLag(feed, r.partition(), r.cursor());
            out.add(new PartitionStatus(
                r.feed(), r.partition(), r.cursor(), r.partitionPaused(), r.feedPaused(),
                r.itemsIngested(), r.itemsRejected(), r.lastPolledAt(), r.lastMovedAt(), lag,
                r.failures(), r.failingSince(), r.lastError()
            ));
        }
        return out;
    }

    public List<ReplayStatus> replays(String feedName) {
        return replays(feedName, false);
    }

    public List<ReplayStatus> replays(String feedName, boolean includeFinished) {
        Feed<?> feed = requireFeed(feedName);
        return requireStore().listReplays(feed.name(), includeFinished);
    }

    public List<FeedHistoryEntry> history(String feedName, int limit) {
        Feed<?> feed = requireFeed(feedName);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return requireStore().history(feed.name(), limit);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        started.set(false);
        keeper.stop();
        closeSourcesOnce();
    }

    // -------------------------------------------------------------------------
    // Internals
    // -------------------------------------------------------------------------

    private void wakePartition(Feed<?> feed, String partition) {
        Varde engine = this.varde;
        if (engine == null) {
            return;
        }
        int woke = engine.admin().runNow(VardeAdmin.Selector.builder(feed.topic()).identifier(partition).limit(100).build());
        if (woke == 0) {
            engine.push(TaskDraft.builder(feed.topic(), partition).coalesce().build());
        }
    }

    private void openSourcesOnce() {
        if (!sourcesOpened.compareAndSet(false, true)) {
            return;
        }
        for (Feed<?> feed : feeds.values()) {
            try {
                feed.source().open();
            } catch (Exception e) {
                throw new VardeException("Failed to open feed source for '" + feed.name() + "'", e);
            }
        }
    }

    private void closeSourcesOnce() {
        if (!sourcesOpened.compareAndSet(true, false)) {
            return;
        }
        for (Feed<?> feed : feeds.values()) {
            try {
                feed.source().close();
            } catch (Exception e) {
                log.warn("Failed to close feed source for '{}'", feed.name(), e);
            }
        }
    }

    private Feed<?> requireFeed(String name) {
        Feed<?> feed = feeds.get(Objects.requireNonNull(name, "feedName"));
        if (feed == null) {
            throw new IllegalArgumentException("Unknown feed: '" + name + "'");
        }
        return feed;
    }

    private Varde requireVarde() {
        Varde engine = this.varde;
        if (engine == null) {
            throw new IllegalStateException("VardeFeeds is not attached to a started Varde engine");
        }
        return engine;
    }

    private FeedStore requireStore() {
        FeedStore s = this.store;
        if (s == null) {
            throw new IllegalStateException("VardeFeeds has not been started");
        }
        return s;
    }

    private DataSource requireDataSource() {
        DataSource ds = this.wrappedDataSource;
        if (ds == null) {
            throw new IllegalStateException("VardeFeeds has not been started");
        }
        return ds;
    }

    private final class LifecycleExtension implements TopicExtension {
        @Override
        public String name() {
            return "varde-feed";
        }

        @Override
        public void onStart(ExtensionContext context) {
            varde = context.varde();
            wrappedDataSource = context.dataSource();
            clock = context.clock();
            if (autoStart) {
                VardeFeeds.this.start();
            }
        }

        @Override
        public void onClose() {
            VardeFeeds.this.close();
        }
    }

    public static final class Builder {
        private final Map<String, Feed<?>> feeds = new LinkedHashMap<>();
        private Duration keeperInterval = DEFAULT_KEEPER_INTERVAL;
        private boolean autoStart = true;
        private boolean migrateSchema = true;

        private Builder() {}

        public Builder feed(Feed<?> feed) {
            Objects.requireNonNull(feed, "feed");
            if (!feed.hasSink()) {
                throw new IllegalStateException(
                    "Feed '" + feed.name() + "' must declare at least one sink via to(...), toDraft(...), route(...), onEntry(...), or onPage(...)");
            }
            if (feeds.putIfAbsent(feed.name(), feed) != null) {
                throw new IllegalArgumentException("Duplicate feed name: '" + feed.name() + "'");
            }
            return this;
        }

        public Builder feeds(Collection<? extends Feed<?>> feeds) {
            for (Feed<?> f : Objects.requireNonNull(feeds, "feeds")) {
                feed(f);
            }
            return this;
        }

        /**
         * Whether {@link Varde#start()} starts feed reading automatically (default {@code true}).
         * Set to {@code false} to defer migration, source opening, and polling until {@link VardeFeeds#start()} is called.
         */
        public Builder autoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        public Builder keeperInterval(Duration keeperInterval) {
            Objects.requireNonNull(keeperInterval, "keeperInterval");
            if (keeperInterval.isNegative() || keeperInterval.isZero()) {
                throw new IllegalArgumentException("keeperInterval must be > 0");
            }
            this.keeperInterval = keeperInterval;
            return this;
        }

        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        public VardeFeeds build() {
            return new VardeFeeds(this);
        }
    }
}
