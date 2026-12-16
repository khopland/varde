package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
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
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.PartitionedSource;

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

    private final ReentrantLock feedLock = new ReentrantLock();
    private final Map<String, Feed<?>> feeds;
    private final Map<String, Feed<?>> pendingTopicMounts = new LinkedHashMap<>();
    private final Set<String> mountedTopics = new LinkedHashSet<>();
    private final Set<String> openedSources = new LinkedHashSet<>();
    private final Map<String, AutoCloseable> partitionListeners = new LinkedHashMap<>();
    private final boolean autoStart;
    private final boolean migrateSchema;
    private final boolean startNewFeedsPaused;

    private final AtomicBoolean migrated = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean configuredOnBuilder;

    private final FeedPoller poller;
    private final FeedPartitionKeeper keeper;

    private volatile @Nullable Varde varde;
    private volatile @Nullable DataSource wrappedDataSource;
    private volatile @Nullable FeedStore store;
    private volatile InstantSource clock = InstantSource.system();

    private VardeFeeds(Builder builder) {
        this.feeds = new LinkedHashMap<>(builder.feeds);
        this.autoStart = builder.autoStart;
        this.migrateSchema = builder.migrateSchema;
        this.startNewFeedsPaused = builder.startNewFeedsPaused;
        this.poller = new FeedPoller(
            started::get, this::requireVarde, this::requireDataSource, this::requireStore, () -> this.clock);
        this.keeper = new FeedPartitionKeeper(
            this::feeds, builder.keeperInterval, () -> !closed.get() && started.get(),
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
        feedLock.lock();
        try {
            return List.copyOf(feeds.values());
        } finally {
            feedLock.unlock();
        }
    }

    /** True once feeds have started (automatically via {@link Varde#start()} or explicitly via {@link #start()}). */
    public boolean isRunning() {
        return started.get() && !closed.get();
    }

    /** Returns {@code true} if a feed named {@code feedName} is currently mounted. */
    public boolean isMounted(String feedName) {
        Objects.requireNonNull(feedName, "feedName");
        feedLock.lock();
        try {
            return feeds.containsKey(feedName);
        } finally {
            feedLock.unlock();
        }
    }

    /**
     * Mounts {@code feed} onto this {@link VardeFeeds} instance. May be called before
     * {@link #configure(Varde.Builder)}, before {@link #start()}, or at runtime while
     * {@code VardeFeeds} is already running.
     *
     * @return a {@link FeedHandle} implementing {@link io.github.khopland.varde.VardeBinding}
     */
    public <E> FeedHandle<E> mount(Feed<E> feed) {
        validateFeed(feed);
        boolean shouldStartNow;
        feedLock.lock();
        try {
            if (feeds.containsKey(feed.name())) {
                throw new IllegalArgumentException("Duplicate feed name: '" + feed.name() + "'");
            }
            feeds.put(feed.name(), feed);
            shouldStartNow = isRunning();
            if (!shouldStartNow && configuredOnBuilder) {
                pendingTopicMounts.put(feed.name(), feed);
            }
        } finally {
            feedLock.unlock();
        }

        if (shouldStartNow) {
            boolean sourceOpened = false;
            boolean topicMounted = false;
            @Nullable AutoCloseable listener = null;
            try {
                FeedStore s = requireStore();
                Varde engine = requireVarde();
                boolean startPaused = feed.startPaused() != null ? feed.startPaused() : startNewFeedsPaused;
            s.ensureFeeds(Map.of(feed.name(), startPaused), clock.instant());
                openSource(feed);
                sourceOpened = true;
                listener = attachPartitionListener(feed);
                engine.mountTopic(feedTopicRegistration(feed));
                topicMounted = true;
                feedLock.lock();
                try {
                    openedSources.add(feed.name());
                    mountedTopics.add(feed.name());
                    if (listener != null) {
                        partitionListeners.put(feed.name(), listener);
                    }
                } finally {
                    feedLock.unlock();
                }
                keeper.seedFeedPartitionsQuietly(feed, false);
            } catch (RuntimeException | Error e) {
                if (listener != null) {
                    closeQuietly(listener, "partition listener for '" + feed.name() + "'");
                }
                if (topicMounted) {
                    Varde engine = this.varde;
                    if (engine != null && engine.isLifecycleActive()) {
                        try {
                            engine.unmountTopic(feed.topic());
                        } catch (RuntimeException suppressed) {
                            e.addSuppressed(suppressed);
                        }
                    }
                }
                if (sourceOpened) {
                    closeSourceQuietly(feed);
                }
                feedLock.lock();
                try {
                    feeds.remove(feed.name(), feed);
                    openedSources.remove(feed.name());
                    mountedTopics.remove(feed.name());
                    partitionListeners.remove(feed.name());
                } finally {
                    feedLock.unlock();
                }
                throw e;
            }
        }
        return new FeedHandle<>(this, feed);
    }

    /**
     * Gracefully unmounts the feed named {@code feedName}, stopping its worker and closing its
     * source without affecting other mounted feeds. Idempotent.
     *
     * @return {@code true} if the feed was mounted and has now been unmounted
     */
    public boolean unmount(String feedName) {
        Objects.requireNonNull(feedName, "feedName");
        @Nullable Feed<?> feed;
        @Nullable AutoCloseable listener;
        boolean wasMounted;
        boolean wasOpened;
        @Nullable Varde engine;

        feedLock.lock();
        try {
            feed = feeds.remove(feedName);
            if (feed == null) {
                return false;
            }
            pendingTopicMounts.remove(feedName);
            listener = partitionListeners.remove(feedName);
            wasMounted = mountedTopics.remove(feedName);
            wasOpened = openedSources.remove(feedName);
            engine = this.varde;
        } finally {
            feedLock.unlock();
        }

        if (listener != null) {
            closeQuietly(listener, "partition listener for '" + feedName + "'");
        }
        if (wasMounted && engine != null && engine.isLifecycleActive()) {
            engine.unmountTopic(feed.topic());
        }
        if (wasOpened) {
            closeSourceQuietly(feed);
        }
        return true;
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
        feedLock.lock();
        try {
            configuredOnBuilder = true;
            for (Feed<?> feed : feeds.values()) {
                builder.topic(feedTopicRegistration(feed));
                mountedTopics.add(feed.name());
            }
            pendingTopicMounts.clear();
        } finally {
            feedLock.unlock();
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
        List<Feed<?>> toOpen;
        List<Feed<?>> toMount;
        feedLock.lock();
        try {
            toOpen = new ArrayList<>(feeds.values());
            toMount = new ArrayList<>(pendingTopicMounts.values());
            pendingTopicMounts.clear();
        } finally {
            feedLock.unlock();
        }
        List<Feed<?>> newlyMounted = new ArrayList<>();
        try {
            SqlSchema schema = SqlSchema.of(engine.schema());
            DataSource schemaDs = schema.wrap(ds);
            FeedStore created = new FeedStore(schemaDs, schema);
            this.store = created;
            if (migrateSchema && !migrated.get()) {
                FeedStore.migrate(schemaDs);
                migrated.set(true);
            }
            if (!toOpen.isEmpty()) {
                Map<String, Boolean> startPausedMap = new LinkedHashMap<>(toOpen.size());
                for (Feed<?> f : toOpen) {
                    startPausedMap.put(f.name(), f.startPaused() != null ? f.startPaused() : startNewFeedsPaused);
                }
                created.ensureFeeds(startPausedMap, clock.instant());
            }
            for (Feed<?> feed : toOpen) {
                openSource(feed);
                @Nullable AutoCloseable listener = attachPartitionListener(feed);
                feedLock.lock();
                try {
                    openedSources.add(feed.name());
                    if (listener != null) {
                        partitionListeners.put(feed.name(), listener);
                    }
                } finally {
                    feedLock.unlock();
                }
            }
            for (Feed<?> feed : toMount) {
                if (!isMounted(feed.name())) {
                    continue;
                }
                engine.mountTopic(feedTopicRegistration(feed));
                newlyMounted.add(feed);
                feedLock.lock();
                try {
                    mountedTopics.add(feed.name());
                } finally {
                    feedLock.unlock();
                }
            }
        } catch (RuntimeException | Error e) {
            // Leave VardeFeeds startable again: a later start() retries from scratch.
            for (Feed<?> feed : newlyMounted) {
                try {
                    engine.unmountTopic(feed.topic());
                } catch (RuntimeException suppressed) {
                    e.addSuppressed(suppressed);
                }
                feedLock.lock();
                try {
                    mountedTopics.remove(feed.name());
                    pendingTopicMounts.put(feed.name(), feed);
                } finally {
                    feedLock.unlock();
                }
            }
            closeAllSourcesAndListeners();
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
        pause(feedName, (String) null, (String) null);
    }

    /**
     * Pauses the whole feed, recording an optional {@code reason} and {@code pausedBy} actor.
     */
    public void pause(String feedName, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, true, reason, pausedBy, clock.instant());
    }

    /** Pauses one partition, whatever its feed does; undo with {@link #resume(String, String)}. */
    public void pause(String feedName, String partition) {
        pause(feedName, partition, null, null);
    }

    /** Pauses one partition, recording an optional {@code reason} and {@code pausedBy} actor. */
    public void pause(String feedName, String partition, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, true, reason, pausedBy, clock.instant());
    }

    /**
     * Resumes the whole feed. Partitions paused on their own stay paused: resume them with
     * {@link #resume(String, String)}.
     */
    public void resume(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, false, null, null, clock.instant());
        keeper.seedFeedPartitions(feed, requireVarde(), requireStore(), clock.instant(), false);
        pollNow(feedName);
    }

    /** Resumes one partition. It is polled again only if its feed isn't paused as a whole. */
    public void resume(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, false, null, null, clock.instant());
        FeedStore.PartitionRow row = requireStore().findPartition(feed.name(), partition).orElse(null);
        if (row == null || !row.completed()) {
            requireVarde().push(TaskDraft.builder(feed.topic(), partition).coalesce().build());
            pollNow(feedName, partition);
        }
    }

    /** Marks all tracked partitions of {@code feedName} as completed and stops polling them. */
    public void complete(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().markCompleted(feed.name(), null, clock.instant());
        requireVarde().admin().cancel(VardeAdmin.Selector.builder(feed.topic()).limit(10_000).build());
    }

    /** Marks {@code partition} of {@code feedName} as completed and stops polling it. */
    public void complete(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().markCompleted(feed.name(), partition, clock.instant());
        requireVarde().cancelPending(feed.topic(), partition);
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
        requireStore().seekPartition(feed.name(), partition, beginning, null, true, "RESET_BEGINNING", clock.instant());
        wakePartition(feed, partition);
    }

    /**
     * Resets every active partition of {@code feedName} to its initial cursor, clears persistent
     * deduplication keys, invokes any configured {@code onReset} callbacks on the {@link Feed} and
     * its {@link PartitionedSource}, unpauses the feed if paused, and wakes all partitions to
     * restart reading immediately.
     */
    public void resetAndRestart(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            String initial = FeedCursors.encodeInitial(feed, p);
            String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
            seeks.add(new FeedStore.PartitionSeek(p, initial, forward));
        }
        FeedStore s = requireStore();
        Instant now = clock.instant();
        if (!seeks.isEmpty()) {
            s.seekAllPartitions(feed.name(), seeks, true, "RESET_RESTART",
                feed.direction().startsBackward() ? "latest" : "beginning", now);
        } else {
            s.clearSeenKeys(feed.name(), null);
        }
        feed.runResetHooks(partitions);
        if (feed.source() instanceof PartitionedSource<?, ?, ?> ps) {
            ps.fireResetHooks(partitions);
        }
        Optional<FeedStore.FeedRow> feedRow = s.findFeed(feed.name());
        if (feedRow.isPresent() && feedRow.get().paused()) {
            s.setPaused(feed.name(), null, false, null, null, now);
        }
        for (String p : partitions) {
            wakePartition(feed, p);
        }
    }

    /**
     * Resets {@code partition} of {@code feedName} to its initial cursor, clears persistent
     * deduplication keys for that partition, invokes any configured {@code onReset} callbacks for
     * that partition, unpauses it if paused, and wakes it to restart reading immediately.
     */
    public void resetAndRestart(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String initial = FeedCursors.encodeInitial(feed, partition);
        String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
        FeedStore s = requireStore();
        Instant now = clock.instant();
        s.seekPartition(feed.name(), partition, initial, forward, true, "RESET_RESTART", now);
        List<String> single = List.of(partition);
        feed.runResetHooks(single);
        if (feed.source() instanceof PartitionedSource<?, ?, ?> ps) {
            ps.fireResetHooks(single);
        }
        s.findPartition(feed.name(), partition)
            .filter(FeedStore.PartitionRow::partitionPaused)
            .ifPresent(_row -> s.setPaused(feed.name(), partition, false, null, null, now));
        wakePartition(feed, partition);
    }

    /** Clears all persisted deduplication keys for {@code feedName}, returning the count removed. */
    public int clearDeduplicationKeys(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        return requireStore().clearSeenKeys(feed.name(), null);
    }

    /** Clears persisted deduplication keys for {@code partition} of {@code feedName}, returning the count removed. */
    public int clearDeduplicationKeys(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        return requireStore().clearSeenKeys(feed.name(), partition);
    }

    /**
     * Publishes synthetic entries into {@value FeedSource#SINGLE} through the feed's filter,
     * persistent deduplication, direct writers, and task routes in a single transaction without
     * advancing the partition's cursor.
     *
     * @return number of accepted, unseen entries actually published
     */
    public <E> int publish(String feedName, List<E> entries) {
        return publish(feedName, FeedSource.SINGLE, entries);
    }

    /**
     * Publishes synthetic entries into {@code partition} through the feed's filter, persistent
     * deduplication, direct writers, and task routes in a single transaction without advancing the
     * partition's cursor.
     *
     * @return number of accepted, unseen entries actually published
     */
    @SuppressWarnings("unchecked")
    public <E> int publish(String feedName, String partition, List<E> entries) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(entries, "entries");
        if (entries.isEmpty()) {
            return 0;
        }
        List<E> accepted = feed.applyFilter(entries);
        if (accepted.isEmpty()) {
            return 0;
        }
        FeedStore s = requireStore();
        Varde engine = requireVarde();
        DataSource ds = requireDataSource();
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            Varde.Pusher pusher = engine.on(conn);
            try {
                Instant now = clock.instant();
                List<E> unseen = FeedPoller.deduplicate(s, conn, feed, partition, accepted, now);
                if (!unseen.isEmpty()) {
                    if (feed.hasWriters()) {
                        feed.writeDirect(unseen, conn);
                    }
                    List<TaskDraft<?>> drafts = feed.routeEntries(partition, unseen);
                    for (TaskDraft<?> draft : drafts) {
                        pusher.push(draft);
                    }
                    s.recordPublished(conn, feed.name(), partition, unseen.size(), now);
                }
                conn.commit();
                pusher.afterCommit();
                return unseen.size();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof RuntimeException re) {
                    throw re;
                }
                if (t instanceof Error err) {
                    throw err;
                }
                throw new VardeException("Failed to publish synthetic entries to " + feed.name() + "/" + partition, t);
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to publish synthetic entries to " + feed.name() + "/" + partition, e);
        }
    }

    /** Read-only peek from the beginning cursor of {@code partition}. Never modifies state. */
    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekBeginning(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        String cursor = FeedCursors.encodeBeginning(feed, partition);
        return FeedCursors.peekForward(feed, partition, cursor, max);
    }

    /**
     * Read-only peek from the latest cursor of {@code partition}. Reads backward when the source
     * implements {@link io.github.khopland.varde.feed.source.ReverseCursorSource}, otherwise reads
     * forward from {@code latest}. Never modifies state.
     */
    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekLatest(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        String latest = FeedCursors.encodeLatest(feed, partition);
        if (feed.source() instanceof io.github.khopland.varde.feed.source.ReverseCursorSource<?, ?>) {
            return FeedCursors.peekBackward(feed, partition, latest, max);
        }
        return FeedCursors.peekForward(feed, partition, latest, max);
    }

    /**
     * Read-only peek from the partition's current stored cursor (falling back to its initial
     * cursor if the partition has not been persisted yet). Never modifies state.
     */
    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekCurrent(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Optional<FeedStore.PartitionRow> row = requireStore().findPartition(feed.name(), partition);
        String cursor = row.map(FeedStore.PartitionRow::cursor).orElse(null);
        if (cursor == null) {
            cursor = FeedCursors.encodeInitial(feed, partition);
        }
        boolean backward = feed.direction() == FeedDirection.BACKWARD
            || (feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD
                && row.map(r -> !r.initialScanDone()).orElse(true));
        return backward
            ? FeedCursors.peekBackward(feed, partition, cursor, max)
            : FeedCursors.peekForward(feed, partition, cursor, max);
    }

    /** Read-only forward peek at {@code cursorText} in {@code partition}. Never modifies state. */
    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekAt(String feedName, String partition, String cursorText, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        return FeedCursors.peekForward(feed, partition, cursorText, max);
    }

    /** Read-only backward peek at {@code cursorText} in {@code partition}. Never modifies state. */
    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekBackward(String feedName, String partition, String cursorText, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        return FeedCursors.peekBackward(feed, partition, cursorText, max);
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
                r.failures(), r.failingSince(), r.lastError(),
                r.pausedAt(), r.pausedReason(), r.pausedBy(),
                r.completed(), r.completedAt(), r.initialScanDone()
            ));
        }
        return out;
    }

    /** Returns the feed-level status snapshot including pause metadata, direction, and partitions. */
    public FeedStatus feedStatus(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        Optional<FeedStore.FeedRow> row = requireStore().findFeed(feed.name());
        List<PartitionStatus> partitions = status(feed.name());
        return new FeedStatus(
            feed.name(),
            row.map(FeedStore.FeedRow::paused).orElse(false),
            row.map(FeedStore.FeedRow::pausedAt).orElse(null),
            row.map(FeedStore.FeedRow::pausedReason).orElse(null),
            row.map(FeedStore.FeedRow::pausedBy).orElse(null),
            feed.direction(),
            feed.hasDeduplication(),
            partitions
        );
    }

    /** Returns feed-level status snapshots for all currently mounted feeds. */
    public List<FeedStatus> feedStatuses() {
        List<Feed<?>> current = feeds();
        List<FeedStatus> out = new ArrayList<>(current.size());
        for (Feed<?> f : current) {
            out.add(feedStatus(f.name()));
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
        closeAllSourcesAndListeners();
    }

    // -------------------------------------------------------------------------
    // Internals
    // -------------------------------------------------------------------------

    private <E> Varde.TopicRegistration<String> feedTopicRegistration(Feed<E> feed) {
        TopicOptions options = TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .batchSize(1)
            .concurrency(feed.concurrency())
            .retryPolicy(FEED_RETRY)
            .build();
        return Varde.TopicRegistration.of(feed.topic(), options, task -> poller.handlePoll(feed, task));
    }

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

    private void openSource(Feed<?> feed) {
        try {
            feed.source().open();
        } catch (Exception e) {
            throw new VardeException("Failed to open feed source for '" + feed.name() + "'", e);
        }
    }

    private @Nullable AutoCloseable attachPartitionListener(Feed<?> feed) {
        if (feed.source() instanceof PartitionedSource<?, ?, ?> ps) {
            return ps.onPartitionsChanged(change -> onDynamicPartitionChange(feed, change));
        }
        return null;
    }

    private void onDynamicPartitionChange(Feed<?> feed, PartitionedSource.PartitionChange change) {
        if (!isRunning() || !isMounted(feed.name())) {
            return;
        }
        Varde engine = this.varde;
        FeedStore s = this.store;
        if (engine == null || s == null) {
            return;
        }
        for (String removed : change.removed()) {
            try {
                engine.cancelPending(feed.topic(), removed);
            } catch (RuntimeException e) {
                log.warn("Failed to cancel pending poll tasks for removed partition {}/{}", feed.name(), removed, e);
            }
        }
        if (!change.added().isEmpty()) {
            try {
                keeper.seedPartitions(feed, change.added(), engine, s, clock.instant(), true);
            } catch (RuntimeException e) {
                log.warn("Failed to seed newly activated partitions {} for feed '{}'", change.added(), feed.name(), e);
            }
        }
    }

    private void closeAllSourcesAndListeners() {
        List<AutoCloseable> listeners;
        List<Feed<?>> toClose = new ArrayList<>();
        feedLock.lock();
        try {
            listeners = new ArrayList<>(partitionListeners.values());
            partitionListeners.clear();
            for (String name : openedSources) {
                Feed<?> feed = feeds.get(name);
                if (feed != null) {
                    toClose.add(feed);
                }
            }
            openedSources.clear();
        } finally {
            feedLock.unlock();
        }
        for (AutoCloseable listener : listeners) {
            closeQuietly(listener, "partition listener");
        }
        for (Feed<?> feed : toClose) {
            closeSourceQuietly(feed);
        }
    }

    private static void closeSourceQuietly(Feed<?> feed) {
        try {
            feed.source().close();
        } catch (Exception e) {
            log.warn("Failed to close feed source for '{}'", feed.name(), e);
        }
    }

    private static void closeQuietly(AutoCloseable closeable, String label) {
        try {
            closeable.close();
        } catch (Exception e) {
            log.warn("Failed to close {}", label, e);
        }
    }

    private static void validateFeed(Feed<?> feed) {
        Objects.requireNonNull(feed, "feed");
        if (!feed.hasSink()) {
            throw new IllegalStateException(
                "Feed '" + feed.name() + "' must declare at least one sink via to(...), toDraft(...), route(...), dispatch(...), onEntry(...), or onPage(...)");
        }
    }

    private Feed<?> requireFeed(String name) {
        Objects.requireNonNull(name, "feedName");
        feedLock.lock();
        try {
            Feed<?> feed = feeds.get(name);
            if (feed == null) {
                throw new IllegalArgumentException("Unknown feed: '" + name + "'");
            }
            return feed;
        } finally {
            feedLock.unlock();
        }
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
        private boolean startNewFeedsPaused;

        private Builder() {}

        public Builder feed(Feed<?> feed) {
            validateFeed(feed);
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

        /**
         * When {@code true}, newly inserted rows in {@code varde.feed} start paused until resumed
         * by an operator. Existing rows retain their persisted pause state across restarts.
         */
        public Builder startNewFeedsPaused(boolean startNewFeedsPaused) {
            this.startNewFeedsPaused = startNewFeedsPaused;
            return this;
        }

        public VardeFeeds build() {
            return new VardeFeeds(this);
        }
    }
}
