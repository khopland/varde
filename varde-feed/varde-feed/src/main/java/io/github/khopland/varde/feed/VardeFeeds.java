package io.github.khopland.varde.feed;

import java.net.URI;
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
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.PartitionedSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Durable feed reader for {@link Varde}.
 *
 * <p>Implements {@code Consumer<Varde.Builder>} for one-line registration and starts automatically
 * with {@link Varde#start()} (unless {@link Builder#autoStart(boolean) autoStart(false)} is set):
 * <pre>{@code
 * VardeFeeds feeds = VardeFeeds.of(new ReleasesFeed());
 *
 * Varde varde = Varde.builder(dataSource)
 *     .configure(feeds)
 *     .handler(new ProcessReleaseHandler())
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

    /** How many old deduplication keys of a feed the keeper deletes in a transaction, and in a round. */
    private static final int SEEN_KEY_BATCH = 5_000;
    private static final int SEEN_KEY_BATCHES = 20;
    private static final Logger log = LoggerFactory.getLogger(VardeFeeds.class);

    private final ReentrantLock feedLock = new ReentrantLock();
    private final Map<String, FeedHandler<?>> registeredHandlers = new LinkedHashMap<>();
    private final Map<String, Feed<?>> feeds = new LinkedHashMap<>();
    private final FeedOptions defaultFeedOptions;
    private final Map<String, List<Consumer<FeedOptions.Builder>>> feedOverrides;
    private final Set<String> openedSources = new LinkedHashSet<>();
    private final Map<String, AutoCloseable> partitionListeners = new LinkedHashMap<>();
    private final boolean autoStart;
    private final boolean migrateSchema;
    private final boolean startNewFeedsPaused;

    private final AtomicBoolean frozen = new AtomicBoolean();
    private final AtomicBoolean migrated = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private final FeedPoller poller;
    private final FeedPartitionKeeper keeper;
    private final FeedLogs logs;

    private volatile @Nullable Varde varde;
    private volatile @Nullable DataSource wrappedDataSource;
    private volatile @Nullable FeedStore store;
    private volatile InstantSource clock = InstantSource.system();

    private VardeFeeds(Builder builder) {
        this.defaultFeedOptions = builder.defaultFeedOptions;
        Map<String, List<Consumer<FeedOptions.Builder>>> ovCopy = new LinkedHashMap<>();
        for (Map.Entry<String, List<Consumer<FeedOptions.Builder>>> e : builder.feedOverrides.entrySet()) {
            ovCopy.put(e.getKey(), List.copyOf(e.getValue()));
        }
        this.feedOverrides = Map.copyOf(ovCopy);
        this.autoStart = builder.autoStart;
        this.migrateSchema = builder.migrateSchema;
        this.startNewFeedsPaused = builder.startNewFeedsPaused;
        FeedObserver observer = FeedObserver.composite(builder.observers);
        this.poller = new FeedPoller(
            started::get, this::requireVarde, this::requireDataSource, this::requireStore, () -> this.clock, observer);
        this.keeper = new FeedPartitionKeeper(
            this::feeds, builder.keeperInterval, () -> !closed.get() && started.get(),
            this::requireVarde, this::requireStore, () -> this.clock, this::housekeeping);
        this.logs = new FeedLogs(this::isRunning, this::wakeRelay, () -> this.varde);
        for (FeedHandler<?> handler : builder.handlers) {
            register(handler);
        }
        for (FeedPublication<?> publication : builder.publications) {
            register(publication);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static VardeFeeds of(FeedHandler<?>... handlers) {
        Builder b = builder();
        for (FeedHandler<?> h : Objects.requireNonNull(handlers, "handlers")) {
            b.handler(h);
        }
        return b.build();
    }

    public static VardeFeeds of(Collection<? extends FeedHandler<?>> handlers) {
        Builder b = builder();
        b.handlers(handlers);
        return b.build();
    }

    /**
     * Registers a {@link FeedHandler} before {@link Varde#start()}. Calling this after
     * {@link Varde#start()} throws {@link IllegalStateException}.
     */
    public <E> void register(FeedHandler<E> handler) {
        Objects.requireNonNull(handler, "handler");
        register(Feed.resolveName(handler.getClass()), handler);
    }

    /**
     * Registers where a {@link PublishedFeed} goes, before {@link Varde#start()}. Each of its sinks
     * becomes a feed named {@code <published feed>-to-<sink>}, which can be paused, sought, replayed
     * and configured like any other.
     */
    public <E> void register(FeedPublication<E> publication) {
        Objects.requireNonNull(publication, "publication");
        feedLock.lock();
        try {
            if (frozen.get()) {
                throw new IllegalStateException("Cannot register published feed '" + publication.name()
                    + "' after Varde.start(); register all feeds before starting");
            }
            logs.register(publication);
            for (FeedPublication.Destination<E> destination : publication.destinations()) {
                register(FeedPublication.relayName(publication.name(), destination.name()),
                    new RelayHandler<>(new FeedLogSource<>(logs, publication, destination.sink()), destination));
            }
        } finally {
            feedLock.unlock();
        }
    }

    private <E> void register(String name, FeedHandler<E> handler) {
        feedLock.lock();
        try {
            if (frozen.get()) {
                throw new IllegalStateException(
                    "Cannot register FeedHandler '" + name + "' after Varde.start(); register all feeds before starting");
            }
            if (registeredHandlers.containsKey(name)) {
                throw new IllegalArgumentException("Duplicate feed name: '" + name + "'");
            }
            Feed<E> compiled = compileFeed(name, handler);
            registeredHandlers.put(name, handler);
            feeds.put(name, compiled);
        } finally {
            feedLock.unlock();
        }
    }

    private <E> Feed<E> compileFeed(String name, FeedHandler<E> handler) {
        FeedOptions.Builder opts = defaultFeedOptions.toBuilder();
        handler.configure(opts);
        List<Consumer<FeedOptions.Builder>> overrides = feedOverrides.get(name);
        if (overrides != null) {
            for (Consumer<FeedOptions.Builder> override : overrides) {
                override.accept(opts);
            }
        }
        return Feed.compile(name, handler, opts.build());
    }

    /** Returns a typed operator client for the given {@link FeedHandler} class. */
    public <E> FeedClient<E> of(Class<? extends FeedHandler<E>> feedClass) {
        return new FeedClient<>(this, Feed.resolveName(feedClass));
    }

    /** Returns an operator client for what {@code sink} of the published {@code feed} has sent. */
    public <E> FeedClient<FeedEvent<E>> sink(Class<? extends PublishedFeed<E>> feed, String sink) {
        return new FeedClient<>(this, FeedPublication.relayName(FeedPublication.resolveName(feed), sink));
    }

    // -------------------------------------------------------------------------
    // Publishing
    // -------------------------------------------------------------------------

    /**
     * Returns an implementation of {@code feed} that appends events to it. Make it once and hand it to
     * the code that appends, which then needs nothing else from here; the Spring Boot starter makes a
     * bean of it. {@link Varde#start()} fails if the feed has no {@link FeedPublication}.
     */
    public <F extends PublishedFeed<?>> F publisher(Class<F> feed) {
        Objects.requireNonNull(feed, "feed");
        return logs.publisher(feed);
    }

    /** Whether a {@link FeedPublication} serves a document at {@code path}. */
    public boolean serves(String path) {
        return logs.serves(Objects.requireNonNull(path, "path"));
    }

    /**
     * Answers a request for a served document. Call it from your web framework for {@code GET} and
     * {@code HEAD}, after checking that the caller may read the feed, and send what it returns. The Spring
     * Boot starter has {@code PublishedFeedEndpoints} for that.
     *
     * @param path        path in the application, as given to {@link FeedPublication.Builder#serve}
     * @param address     the full address requested, with its query: the document's links are made from it
     * @param ifNoneMatch the request's {@code If-None-Match} header, if it has one
     * @return empty if nothing is served at {@code path}
     */
    public Optional<FeedResponse> serve(String path, URI address, @Nullable String ifNoneMatch) {
        return logs.serve(Objects.requireNonNull(path, "path"), Objects.requireNonNull(address, "address"), ifNoneMatch);
    }

    /** Returns read-only descriptors for all registered feeds. */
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

    /** Returns {@code true} if a feed named {@code feedName} is registered. */
    public boolean isRegistered(String feedName) {
        Objects.requireNonNull(feedName, "feedName");
        feedLock.lock();
        try {
            return feeds.containsKey(feedName);
        } finally {
            feedLock.unlock();
        }
    }

    /**
     * Registers Varde Feeds' lifecycle extension on {@code builder}. Use via
     * {@code Varde.builder(ds).configure(feeds)}.
     */
    @Override
    public void accept(Varde.Builder builder) {
        configure(builder);
    }

    /**
     * Registers Varde Feeds' lifecycle extension on {@code builder}. Call before
     * {@link Varde.Builder#build()}.
     */
    public Varde.Builder configure(Varde.Builder builder) {
        Objects.requireNonNull(builder, "builder");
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
        feedLock.lock();
        try {
            toOpen = new ArrayList<>(feeds.values());
        } finally {
            feedLock.unlock();
        }
        try {
            SqlSchema schema = SqlSchema.of(engine.schema());
            DataSource schemaDs = schema.wrap(ds);
            FeedStore created = new FeedStore(schemaDs, schema);
            this.store = created;
            if (migrateSchema && !migrated.get()) {
                FeedStore.migrate(schemaDs);
                migrated.set(true);
            }
            logs.start(new FeedLogStore(schemaDs, schema));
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
        } catch (RuntimeException | Error e) {
            closeAllSourcesAndListeners();
            started.set(false);
            throw e;
        }
        keeper.seedAllQuietly(false);
        keeper.start();
    }

    /**
     * Test support: returns every feed to where a first start leaves it. Deletes all partitions with their cursors,
     * replays, history, deduplication keys and pause flags, and every published feed's events, then registers the
     * feeds again and seeds their first polls. For tests sharing one database, such as {@code @VardeTest}, whose
     * {@code VardeTester.reset()} calls it after wiping the tasks while no worker claims; never on a live system.
     *
     * @throws IllegalStateException if the feeds have not started
     */
    public void resetForTests() {
        FeedStore s = requireStore();
        s.deleteAllForTests();
        logs.resetForTests();
        List<Feed<?>> registered = feeds();
        Map<String, Boolean> startPausedMap = new LinkedHashMap<>(registered.size());
        for (Feed<?> f : registered) {
            startPausedMap.put(f.name(), f.startPaused() != null ? f.startPaused() : startNewFeedsPaused);
        }
        s.ensureFeeds(startPausedMap, clock.instant());
        keeper.seedAllOrThrow();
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

    public void pause(String feedName) {
        pause(feedName, (String) null, (String) null);
    }

    public void pause(String feedName, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, true, reason, pausedBy, clock.instant());
    }

    public void pause(String feedName, String partition) {
        pause(feedName, partition, null, null);
    }

    public void pause(String feedName, String partition, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, true, reason, pausedBy, clock.instant());
    }

    public void resume(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().setPaused(feed.name(), null, false, null, null, clock.instant());
        keeper.seedFeedPartitions(feed, requireVarde(), requireStore(), clock.instant(), false);
        pollNow(feedName);
    }

    public void resume(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().setPaused(feed.name(), partition, false, null, null, clock.instant());
        FeedStore.PartitionRow row = requireStore().findPartition(feed.name(), partition).orElse(null);
        if (row == null || !row.completed()) {
            requireVarde().push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
            pollNow(feedName, partition);
        }
    }

    public void complete(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().markCompleted(feed.name(), null, clock.instant());
        requireVarde().admin().cancel(VardeAdmin.Selector.builder(feed.topicName()).limit(10_000).build());
    }

    public void complete(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        requireStore().markCompleted(feed.name(), partition, clock.instant());
        requireVarde().cancelPending(feed.topicName(), partition);
    }

    /**
     * Whether a partition sought to one cursor has finished its initial backward scan:
     * {@link FeedDirection#BACKWARD_THEN_FORWARD} reads forward from there and continuous
     * {@link FeedDirection#BACKWARD} treats the sought cursor as its lower high-water mark.
     * {@link #resetAndRestart(String)} starts the initial scan over instead.
     */
    private static boolean initialScanDoneOnSeek(Feed<?> feed) {
        return feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD
            || feed.direction() == FeedDirection.BACKWARD;
    }

    private static @Nullable String lowerOnSeek(Feed<?> feed, String cursor) {
        return feed.direction() == FeedDirection.BACKWARD ? cursor : null;
    }

    /**
     * Moves the partition's cursor. A {@link FeedDirection#BACKWARD_THEN_FORWARD} feed reads forward from
     * it, without finishing its backward scan; a continuous {@link FeedDirection#BACKWARD} feed treats it
     * as its new high-water mark and scans future bursts down to it.
     */
    public void seek(String feedName, String partition, String cursorText) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        requireStore().seekPartition(feed.name(), partition, cursorText, null,
            lowerOnSeek(feed, cursorText), null, initialScanDoneOnSeek(feed), false, "SEEK", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetToBeginning(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String beginning = FeedCursors.encodeBeginning(feed, partition);
        requireStore().seekPartition(feed.name(), partition, beginning, null,
            lowerOnSeek(feed, beginning), null, initialScanDoneOnSeek(feed), true, "RESET_BEGINNING", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetAndRestart(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            String initial = FeedCursors.encodeInitial(feed, p);
            String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
            String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
            seeks.add(new FeedStore.PartitionSeek(p, initial, forward, null, upper, false));
        }
        FeedStore s = requireStore();
        Instant now = clock.instant();
        if (!seeks.isEmpty()) {
            s.seekAllPartitions(feed.name(), seeks, true, "RESET_RESTART",
                feed.direction().startsBackward() ? "latest" : "beginning", now);
        } else {
            s.clearRunSeenKeys(feed.name(), null);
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

    public void resetAndRestart(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String initial = FeedCursors.encodeInitial(feed, partition);
        String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
        String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
        FeedStore s = requireStore();
        Instant now = clock.instant();
        s.seekPartition(feed.name(), partition, initial, forward, null, upper, false, true, "RESET_RESTART", now);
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

    public int clearDeduplicationKeys(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        FeedStore s = requireStore();
        return s.clearSeenKeys(feed.name(), null) + s.clearRunSeenKeys(feed.name(), null);
    }

    public int clearDeduplicationKeys(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        FeedStore s = requireStore();
        return s.clearSeenKeys(feed.name(), partition) + s.clearRunSeenKeys(feed.name(), partition);
    }

    /**
     * Runs synthetic entries through the filter, deduplication and handler of a feed this application
     * reads, without moving its cursor. To publish a feed of your own, see {@link PublishedFeed#append}.
     */
    public <E> int inject(String feedName, List<E> entries) {
        return inject(feedName, FeedSource.SINGLE, entries);
    }

    @SuppressWarnings("unchecked")
    public <E> int inject(String feedName, String partition, List<E> entries) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(entries, "entries");
        if (feed.isRelay()) {
            throw new UnsupportedOperationException(
                "Feed '" + feedName + "' sends a published feed to a sink; append to the published feed instead");
        }
        if (entries.isEmpty()) {
            return 0;
        }
        @Nullable String prevFeed = MDC.get(FeedPoller.MDC_FEED);
        @Nullable String prevPartition = MDC.get(FeedPoller.MDC_PARTITION);
        MDC.put(FeedPoller.MDC_FEED, feed.name());
        MDC.put(FeedPoller.MDC_PARTITION, partition);
        try {
            List<E> accepted;
            try {
                accepted = feed.applyFilter(entries);
            } catch (Exception e) {
                throw FeedStore.wrap(e, "Failed to filter synthetic entries for " + feed.name() + "/" + partition);
            }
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
                    List<E> unseen = feed.dedupScope() == DedupScope.RUN
                        ? FeedPoller.deduplicateInMemory(feed, accepted, Set.of(), new LinkedHashSet<>())
                        : FeedPoller.deduplicate(s, conn, feed, partition, accepted, now);
                    if (!unseen.isEmpty()) {
                        List<TaskDraft<?>> drafts = new ArrayList<>();
                        FeedContext ctx = new FeedContext(partition, conn, drafts);
                        feed.processPage(unseen, ctx);
                        for (TaskDraft<?> draft : drafts) {
                            pusher.push(draft);
                        }
                        s.recordInjected(conn, feed.name(), partition, unseen.size(), now);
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
                    throw new VardeException("Failed to inject synthetic entries to " + feed.name() + "/" + partition, t);
                } finally {
                    if (!conn.isClosed()) {
                        conn.setAutoCommit(prevAuto);
                    }
                }
            } catch (SQLException e) {
                throw new VardeException("Failed to inject synthetic entries to " + feed.name() + "/" + partition, e);
            }
        } finally {
            FeedPoller.restoreMdc(FeedPoller.MDC_FEED, prevFeed);
            FeedPoller.restoreMdc(FeedPoller.MDC_PARTITION, prevPartition);
        }
    }

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekBeginning(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        String cursor = FeedCursors.encodeBeginning(feed, partition);
        return FeedCursors.peekForward(feed, partition, cursor, max);
    }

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
            || feed.direction() == FeedDirection.BACKWARD_ONCE
            || (feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD
                && row.map(r -> !r.initialScanDone()).orElse(true));
        return backward
            ? FeedCursors.peekBackward(feed, partition, cursor, max)
            : FeedCursors.peekForward(feed, partition, cursor, max);
    }

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekAt(String feedName, String partition, String cursorText, int max) {
        Feed<E> feed = (Feed<E>) requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        return FeedCursors.peekForward(feed, partition, cursorText, max);
    }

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
        requireStore().seekPartition(feed.name(), partition, latest, null,
            lowerOnSeek(feed, latest), null, initialScanDoneOnSeek(feed), false, "RESET_LATEST", clock.instant());
        wakePartition(feed, partition);
    }

    public void seekToTime(String feedName, String partition, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String cursor = FeedCursors.encodeAtTime(feed, partition, time);
        requireStore().seekPartition(feed.name(), partition, cursor, null,
            lowerOnSeek(feed, cursor), null, initialScanDoneOnSeek(feed), false, "SEEK_TIME", clock.instant());
        wakePartition(feed, partition);
    }

    public void seekToTime(String feedName, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            String cursor = FeedCursors.encodeAtTime(feed, p, time);
            seeks.add(new FeedStore.PartitionSeek(
                p, cursor, null, lowerOnSeek(feed, cursor), null, initialScanDoneOnSeek(feed)));
        }
        requireStore().seekAllPartitions(feed.name(), seeks, false, "SEEK_TIME_ALL", time.toString(), clock.instant());
        for (String p : partitions) {
            wakePartition(feed, p);
        }
    }

    public void skipFailing(String feedName) {
        skipFailing(feedName, 1);
    }

    public void skipFailing(String feedName, int count) {
        Feed<?> feed = requireFeed(feedName);
        if (feed.isRelay()) {
            throw new UnsupportedOperationException(
                "Feed '" + feed.name() + "' relays a published feed to a sink; seek past the failing entry instead");
        }
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1, not " + count);
        }
        requireStore().addSkipFailing(feed.name(), count, clock.instant());
        pollNow(feedName);
    }

    public void pollNow(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireVarde().admin().runNow(VardeAdmin.Selector.builder(feed.topicName()).limit(10_000).build());
    }

    public void pollNow(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Varde engine = requireVarde();
        int woke = engine.admin().runNow(VardeAdmin.Selector.builder(feed.topicName()).identifier(partition).limit(100).build());
        if (woke == 0) {
            engine.push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
        }
    }

    static TaskDraft<String> replayPoll(Feed<?> feed, String replayId) {
        return TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, REPLAY_LANE_PREFIX + replayId).coalesce().build();
    }

    /**
     * Reads part of a partition again, beside its own polls, pushing what it gives anew. It waits while the
     * feed or the partition is paused.
     *
     * @return the replay's id
     */
    public String replay(String feedName, String partition, String fromCursor, String toCursor) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(fromCursor, "fromCursor");
        Objects.requireNonNull(toCursor, "toCursor");
        FeedCursors.validateReplayBounds(feed, partition, fromCursor, toCursor);
        if (feed.isRelay() && Long.parseLong(fromCursor) < Long.parseLong(FeedCursors.encodeBeginning(feed, partition))) {
            throw new IllegalArgumentException("Events after " + fromCursor + " were deleted by the published feed's retention;"
                + " the oldest cursor left is " + FeedCursors.encodeBeginning(feed, partition));
        }
        String id = UUID.randomUUID().toString();
        FeedStore s = requireStore();
        Varde engine = requireVarde();
        // Together, so no replay is left running without a task that runs it.
        try (Connection conn = requireDataSource().getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            Varde.Pusher pusher = engine.on(conn);
            try {
                s.createReplay(conn, id, feed.name(), partition, fromCursor, toCursor, clock.instant());
                pusher.push(replayPoll(feed, id));
                conn.commit();
                pusher.afterCommit();
            } catch (Throwable t) {
                FeedStore.rollbackQuietly(conn, t);
                throw FeedStore.wrap(t, "Failed to create replay " + id);
            } finally {
                FeedStore.restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to create replay " + id, e);
        }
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

    private <E> InternalTopic<String> feedInternalTopic(Feed<E> feed) {
        RetryPolicy customRetry = feed.options().retryPolicy();
        RetryPolicy retryPolicy = customRetry != null
            ? customRetry.notCounting(FeedChangedException.class)
            : FEED_RETRY;
        TopicOptions options = TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .batchSize(1)
            .concurrency(feed.concurrency())
            .retryPolicy(retryPolicy)
            .build();
        return InternalTopic.of(feed.topicName(), FeedPoller.STRING_TYPE, options, task -> poller.handlePoll(feed, task));
    }

    private void wakePartition(Feed<?> feed, String partition) {
        Varde engine = this.varde;
        if (engine == null) {
            return;
        }
        int woke = engine.admin().runNow(VardeAdmin.Selector.builder(feed.topicName()).identifier(partition).limit(100).build());
        if (woke == 0) {
            engine.push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
        }
    }

    private void housekeeping() {
        logs.deleteOldEvents();
        FeedStore s = requireStore();
        Instant now = clock.instant();
        for (Feed<?> feed : feeds()) {
            if (feed.hasDeduplication() && feed.dedupScope() == DedupScope.PERSISTENT) {
                deleteOldSeenKeys(s, feed, now);
            }
        }
    }

    private void deleteOldSeenKeys(FeedStore s, Feed<?> feed, Instant now) {
        try {
            Instant before = now.minus(feed.dedupRetention());
            int batches = 0;
            while (isRunning() && batches++ < SEEN_KEY_BATCHES
                && s.pruneSeenKeys(feed.name(), before, SEEN_KEY_BATCH) == SEEN_KEY_BATCH) {
                // The next batch; what is left after the last waits for the keeper's next round.
            }
        } catch (RuntimeException e) {
            log.warn("Failed to delete the old deduplication keys of feed '{}'", feed.name(), e);
        }
    }

    /** Polls a sink's feed now, unless it is paused or backing off after a failure. */
    private void wakeRelay(String feedName) {
        Feed<?> feed = requireFeed(feedName);
        requireStore().findPartition(feedName, FeedSource.SINGLE)
            .filter(row -> !row.paused() && !row.completed() && row.failingSince() == null)
            .ifPresent(_row -> wakePartition(feed, FeedSource.SINGLE));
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
        if (!isRunning()) {
            return;
        }
        Varde engine = this.varde;
        FeedStore s = this.store;
        if (engine == null || s == null) {
            return;
        }
        for (String removed : change.removed()) {
            try {
                engine.cancelPending(feed.topicName(), removed);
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
        public void onBeforeStart(InternalTopicRegistrar registrar) {
            feedLock.lock();
            try {
                frozen.set(true);
                for (String overrideName : feedOverrides.keySet()) {
                    if (!feeds.containsKey(overrideName)) {
                        throw new IllegalArgumentException(
                            "Feed options override configured for unknown feed '" + overrideName
                                + "' (registered feeds: " + feeds.keySet() + ")");
                    }
                }
                for (Feed<?> feed : feeds.values()) {
                    registrar.register(feedInternalTopic(feed));
                }
            } finally {
                feedLock.unlock();
            }
        }

        @Override
        public void onStart(ExtensionContext context) {
            varde = context.varde();
            wrappedDataSource = context.dataSource();
            clock = context.clock();
            logs.attach(context.codecs(), context.transactionBinding(), clock);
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
        private final List<FeedHandler<?>> handlers = new ArrayList<>();
        private final List<FeedPublication<?>> publications = new ArrayList<>();
        private final List<FeedObserver> observers = new ArrayList<>();
        private FeedOptions defaultFeedOptions = FeedOptions.defaults();
        private final Map<String, List<Consumer<FeedOptions.Builder>>> feedOverrides = new LinkedHashMap<>();
        private Duration keeperInterval = DEFAULT_KEEPER_INTERVAL;
        private boolean autoStart = true;
        private boolean migrateSchema = true;
        private boolean startNewFeedsPaused;

        private Builder() {}

        public Builder handler(FeedHandler<?> handler) {
            handlers.add(Objects.requireNonNull(handler, "handler"));
            return this;
        }

        public Builder handlers(Collection<? extends FeedHandler<?>> handlers) {
            for (FeedHandler<?> h : Objects.requireNonNull(handlers, "handlers")) {
                handler(h);
            }
            return this;
        }

        /** Publishes {@code feed} as {@code configure} says; see {@link FeedPublication}. */
        public <E> Builder publish(
            Class<? extends PublishedFeed<E>> feed,
            Consumer<FeedPublication.Builder<E>> configure
        ) {
            return publish(FeedPublication.of(feed, configure));
        }

        public Builder publish(FeedPublication<?> publication) {
            publications.add(Objects.requireNonNull(publication, "publication"));
            return this;
        }

        /** Sets global base {@link FeedOptions} applied before each handler's {@link FeedHandler#configure}. */
        public Builder defaultFeedOptions(FeedOptions defaults) {
            this.defaultFeedOptions = Objects.requireNonNull(defaults, "defaults");
            return this;
        }

        /** Customizes global base {@link FeedOptions} applied before each handler's {@link FeedHandler#configure}. */
        public Builder defaultFeedOptions(Consumer<FeedOptions.Builder> customizer) {
            Objects.requireNonNull(customizer, "customizer");
            FeedOptions.Builder b = this.defaultFeedOptions.toBuilder();
            customizer.accept(b);
            this.defaultFeedOptions = b.build();
            return this;
        }

        /** Applies an external option override for {@code feedClass} after {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(
            Class<? extends FeedHandler<?>> feedClass,
            Consumer<FeedOptions.Builder> override
        ) {
            return overrideFeedOptions(Feed.resolveName(feedClass), override);
        }

        /** Applies an external option override for {@code feedName} after {@link FeedHandler#configure}. */
        public Builder overrideFeedOptions(String feedName, Consumer<FeedOptions.Builder> override) {
            Objects.requireNonNull(feedName, "feedName");
            Objects.requireNonNull(override, "override");
            feedOverrides.computeIfAbsent(feedName, _ -> new ArrayList<>()).add(override);
            return this;
        }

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

        /** Registers a {@link FeedObserver} notified of every feed poll and replay step. */
        public Builder observer(FeedObserver observer) {
            observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public Builder startNewFeedsPaused(boolean startNewFeedsPaused) {
            this.startNewFeedsPaused = startNewFeedsPaused;
            return this;
        }

        public VardeFeeds build() {
            return new VardeFeeds(this);
        }
    }
}
