package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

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
    private static final int MAX_ERROR_LENGTH = 2_000;
    private static final int QUEUED_PAGE = 500;
    private static final RetryPolicy FEED_RETRY = RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5))
        .forever()
        .notCounting(FeedChangedException.class);

    private static final Logger log = LoggerFactory.getLogger(VardeFeeds.class);

    private final Map<String, Feed<?>> feeds;
    private final Duration keeperInterval;
    private final boolean autoStart;
    private final boolean migrateSchema;

    private final AtomicBoolean sourcesOpened = new AtomicBoolean();
    private final AtomicBoolean migrated = new AtomicBoolean();
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wakeCond = wakeLock.newCondition();

    private volatile @Nullable Varde varde;
    private volatile @Nullable DataSource wrappedDataSource;
    private volatile @Nullable FeedStore store;
    private volatile InstantSource clock = InstantSource.system();
    private volatile @Nullable Thread keeperThread;

    private VardeFeeds(Builder builder) {
        this.feeds = Collections.unmodifiableMap(new LinkedHashMap<>(builder.feeds));
        this.keeperInterval = builder.keeperInterval;
        this.autoStart = builder.autoStart;
        this.migrateSchema = builder.migrateSchema;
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
            builder.topic(feed.topic(), options, task -> handlePoll(feed, task));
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
        seedAllQuietly(false);
        startKeeper();
    }

    /**
     * Seeds poll tasks for all current partitions of all feeds immediately. Every feed is tried;
     * if any fails, the first failure is thrown with the others suppressed.
     */
    public void seedAllPartitions() {
        Varde engine = requireVarde();
        FeedStore s = requireStore();
        Instant now = clock.instant();
        @Nullable RuntimeException failure = null;
        for (Feed<?> feed : feeds.values()) {
            try {
                seedFeedPartitions(feed, engine, s, now, false);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Seeds every feed, logging (not throwing) per-feed failures. With {@code onlyMissing} (the
     * keeper) only partitions with no poll task at all (ready, scheduled, active or retrying) get
     * one, so the keeper never adds a second poll task, never pulls a scheduled poll forward, and
     * never cuts a retry's backoff short.
     */
    private void seedAllQuietly(boolean onlyMissing) {
        Varde engine = requireVarde();
        FeedStore s = requireStore();
        Instant now = clock.instant();
        for (Feed<?> feed : feeds.values()) {
            try {
                seedFeedPartitions(feed, engine, s, now, onlyMissing);
            } catch (RuntimeException e) {
                log.warn("Failed to seed partitions of feed '{}'; the keeper retries in {}", feed.name(), keeperInterval, e);
            }
        }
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
        seedFeedPartitions(feed, requireVarde(), requireStore(), clock.instant(), false);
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
        validateCursorText(feed, cursorText);
        requireStore().seekPartition(feed.name(), partition, cursorText, "SEEK", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetToBeginning(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String beginning = encodeBeginning(feed, partition);
        requireStore().seekPartition(feed.name(), partition, beginning, "RESET_BEGINNING", clock.instant());
        wakePartition(feed, partition);
    }

    public void resetToLatest(String feedName, String partition) {
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String latest = encodeLatest(feed, partition);
        requireStore().seekPartition(feed.name(), partition, latest, "RESET_LATEST", clock.instant());
        wakePartition(feed, partition);
    }

    public void seekToTime(String feedName, String partition, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        Feed.checkPartition(partition);
        String cursor = encodeAtTime(feed, partition, time);
        requireStore().seekPartition(feed.name(), partition, cursor, "SEEK_TIME", clock.instant());
        wakePartition(feed, partition);
    }

    /** Atomically moves every partition of {@code feedName} to {@code time} in a single transaction. */
    public void seekToTime(String feedName, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = requireFeed(feedName);
        List<String> partitions = readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            seeks.add(new FeedStore.PartitionSeek(p, encodeAtTime(feed, p, time)));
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
        validateReplayBounds(feed, partition, fromCursor, toCursor);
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
        String from = encodeAtTime(feed, partition, fromTime);
        String to = encodeAtTime(feed, partition, toTime);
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
            Long lag = computeLag(feed, r.partition(), r.cursor());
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
        wakeLock.lock();
        try {
            wakeCond.signalAll();
        } finally {
            wakeLock.unlock();
        }
        Thread t = keeperThread;
        keeperThread = null;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        closeSourcesOnce();
    }

    // -------------------------------------------------------------------------
    // Poll execution
    // -------------------------------------------------------------------------

    private <E> Decision handlePoll(Feed<E> feed, Task<String> task) throws Exception {
        if (!started.get()) {
            return Decision.later(feed.pollInterval());
        }
        String identifier = task.identifier();
        if (identifier.startsWith(REPLAY_LANE_PREFIX)) {
            return handleReplayPoll(feed, identifier.substring(REPLAY_LANE_PREFIX.length()), task);
        }
        if (task.failures() > 0) {
            notePreviousFailure(feed, identifier, task);
        }
        try {
            return feed.acknowledged() ? handleAckPoll(feed, identifier, task) : handleCursorPoll(feed, identifier, task);
        } catch (FeedChangedException e) {
            throw e; // a concurrent seek or poll, not a failure of the feed
        } catch (Exception e) {
            recordFailureQuietly(feed, identifier, describe(e));
            throw e;
        }
    }

    /**
     * A retry whose previous attempt failed after the handler returned (a direct writer or the
     * commit itself) hasn't marked the partition failing yet: do it from the recorded attempt error.
     */
    private void notePreviousFailure(Feed<?> feed, String partition, Task<String> task) {
        try {
            Optional<FeedStore.PartitionRow> row = requireStore().findPartition(feed.name(), partition);
            if (row.isEmpty() || row.get().failingSince() != null) {
                return;
            }
            requireVarde().admin().attemptErrors(task.id()).stream()
                .max(Comparator.comparingInt(VardeAdmin.AttemptError::attempt))
                .filter(err -> err.kind() != VardeAdmin.AttemptKind.UNCOUNTED_RETRY)
                .ifPresent(err -> requireStore().recordFailure(feed.name(), partition,
                    truncate(Objects.requireNonNullElse(err.error(), "Previous poll failed")), clock.instant()));
        } catch (RuntimeException e) {
            log.debug("Failed to note the previous failure of {}/{}", feed.name(), partition, e);
        }
    }

    private void recordFailureQuietly(Feed<?> feed, String partition, String error) {
        try {
            requireStore().recordFailure(feed.name(), partition, error, clock.instant());
        } catch (RuntimeException e) {
            log.warn("Failed to mark {}/{} failing", feed.name(), partition, e);
        }
    }

    private <E, C> Decision handleCursorPoll(Feed<E> feed, String partition, Task<String> task) throws Exception {
        FeedStore s = requireStore();
        CursorSource<E, C> source = feed.cursorSource();
        Instant now = clock.instant();

        FeedStore.PartitionRow row = s.findPartition(feed.name(), partition).orElse(null);
        if (row == null || row.cursor() == null) {
            String initial = encodeChecked(source.cursors(), source.beginning(partition));
            row = s.ensurePartition(feed.name(), partition, initial, now);
            if (row.cursor() == null) {
                s.seekPartition(feed.name(), partition, initial, "INIT", now);
                row = s.findPartition(feed.name(), partition)
                    .orElseThrow(() -> new VardeException("Partition disappeared: " + feed.name() + "/" + partition));
            }
        }
        if (row.paused()) {
            return Decision.success();
        }

        String currentText = Objects.requireNonNull(row.cursor(), "cursor");
        C cursor = source.cursors().decode(currentText);
        Page<E, C> page = source.read(partition, cursor, feed.pageSize());
        String nextText = encodeChecked(source.cursors(), page.next());

        if (page.isEmpty() && nextText.equals(currentText)) {
            s.recordEmptyPoll(feed.name(), partition, row.version(), clock.instant());
            return pollAgainLater(feed, partition, task);
        }

        // Fast in-memory filtering before any TaskDraft creation or DB writes
        List<E> accepted = feed.applyFilter(page.entries());
        List<TaskDraft<?>> drafts = feed.routeEntries(accepted);
        for (TaskDraft<?> draft : drafts) {
            task.push(draft);
        }

        TaskDraft.Builder<String> nextPoll = TaskDraft.builder(feed.topic(), partition).coalesce();
        if (!page.more()) {
            nextPoll.delay(feed.pollInterval());
        }
        task.push(nextPoll.build());

        final long expectedVersion = row.version();
        final int acceptedCount = accepted.size();
        task.onCommit(conn -> {
            if (!accepted.isEmpty() && feed.hasWriters()) {
                try {
                    feed.writeDirect(accepted, conn);
                } catch (SQLException e) {
                    throw e;
                } catch (Exception e) {
                    throw new VardeException("Direct feed writer failed on " + feed.name() + "/" + partition, e);
                }
            }
            if (!s.advancePartition(conn, feed.name(), partition, expectedVersion, nextText, acceptedCount, 0, true, clock.instant())) {
                throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
            }
        });
        return Decision.success();
    }

    private <E, R> Decision handleAckPoll(Feed<E> feed, String lane, Task<String> task) throws Exception {
        FeedStore s = requireStore();
        Varde engine = requireVarde();
        DataSource ds = requireDataSource();
        AckSource<E, R> source = feed.ackSource();
        Instant now = clock.instant();

        FeedStore.PartitionRow row = s.ensurePartition(feed.name(), lane, null, now);
        if (row.paused()) {
            return Decision.success();
        }

        List<Delivery<E, R>> deliveries = source.receive(lane, feed.pageSize());
        if (deliveries.isEmpty()) {
            s.recordEmptyPoll(feed.name(), lane, row.version(), clock.instant());
            return pollAgainLater(feed, lane, task);
        }

        // Take each delivery on its own. One that can't be decoded, filtered or routed (a "poison"
        // delivery) is handled by the feed's PoisonPolicy: DEAD_LETTER rejects it and goes on; HALT
        // (the default) commits what came before it, gives it and the rest back to the broker, and
        // fails the poll so the lane retries with backoff and shows as failing until fixed. An
        // operator's skipFailing allowance rejects one such delivery instead of halting.
        List<R> receipts = new ArrayList<>(deliveries.size());
        List<R> rejected = new ArrayList<>();
        List<R> released = new ArrayList<>();
        List<E> accepted = new ArrayList<>(deliveries.size());
        List<TaskDraft<?>> drafts = new ArrayList<>();
        @Nullable Exception haltCause = null;
        @Nullable String haltDetail = null;
        try {
            for (int i = 0; i < deliveries.size(); i++) {
                Delivery<E, R> d = deliveries.get(i);
                @Nullable Exception failure = d.failure();
                List<E> kept = List.of();
                List<TaskDraft<?>> routed = List.of();
                if (failure == null) {
                    try {
                        kept = feed.applyFilter(List.of(d.entry()));
                        routed = feed.routeEntries(kept);
                    } catch (Exception e) {
                        failure = e;
                    }
                }
                if (failure != null) {
                    String detail = describe(d, failure);
                    if (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                        log.error("Feed {}/{}: {}; rejecting it (DEAD_LETTER)", feed.name(), lane, detail, failure);
                        rejected.add(d.receipt());
                        continue;
                    }
                    if (s.takeSkipFailing(feed.name(), lane, detail, clock.instant())) {
                        log.warn("Feed {}/{}: {}; rejecting it as allowed by skipFailing", feed.name(), lane, detail, failure);
                        rejected.add(d.receipt());
                        continue;
                    }
                    haltCause = failure;
                    haltDetail = detail;
                    for (int j = i; j < deliveries.size(); j++) {
                        released.add(deliveries.get(j).receipt());
                    }
                    break;
                }
                receipts.add(d.receipt());
                accepted.addAll(kept);
                drafts.addAll(routed);
            }
        } catch (Throwable t) {
            List<R> all = new ArrayList<>(deliveries.size());
            for (Delivery<E, R> d : deliveries) {
                all.add(d.receipt());
            }
            nackQuietly(source, lane, all, t);
            throw t;
        }
        if (!released.isEmpty()) {
            try {
                source.nack(lane, released);
            } catch (Exception e) {
                log.warn("Failed to release {} deliveries on feed {}/{}; the broker redelivers them after its timeout",
                    released.size(), feed.name(), lane, e);
            }
        }
        if (!rejected.isEmpty()) {
            try {
                source.reject(lane, rejected);
            } catch (Exception e) {
                log.warn("Failed to reject {} deliveries on feed {}/{}; the broker may redeliver them",
                    rejected.size(), feed.name(), lane, e);
            }
        }
        boolean halting = haltCause != null;
        if (halting && receipts.isEmpty() && rejected.isEmpty()) {
            return halt(feed, lane, Objects.requireNonNull(haltCause), Objects.requireNonNull(haltDetail));
        }

        // Commit direct DB writes + downstream pushes + partition fence in one transaction, then ack post-commit.
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            Varde.Pusher pusher = engine.on(conn);
            try {
                if (!accepted.isEmpty() && feed.hasWriters()) {
                    feed.writeDirect(accepted, conn);
                }
                for (TaskDraft<?> draft : drafts) {
                    pusher.push(draft);
                }
                if (!s.advancePartition(conn, feed.name(), lane, row.version(), null, accepted.size(), rejected.size(), !halting,
                        clock.instant())) {
                    throw new FeedChangedException("Ack lane changed concurrently: " + feed.name() + "/" + lane);
                }
                conn.commit();
                pusher.afterCommit();
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                nackQuietly(source, lane, receipts, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        }

        try {
            if (!receipts.isEmpty()) {
                source.ack(lane, receipts);
            }
        } catch (Exception e) {
            log.warn("Failed to ack {} deliveries on feed {}/{} after commit; broker may redeliver",
                receipts.size(), feed.name(), lane, e);
        }
        if (halting) {
            return halt(feed, lane, Objects.requireNonNull(haltCause), Objects.requireNonNull(haltDetail));
        }

        TaskDraft.Builder<String> nextPoll = TaskDraft.builder(feed.topic(), lane).coalesce();
        if (deliveries.size() < feed.pageSize()) {
            nextPoll.delay(feed.pollInterval());
        }
        task.push(nextPoll.build());
        return Decision.success();
    }

    @SuppressWarnings("unchecked")
    private <E, C> Decision handleReplayPoll(Feed<E> feed, String replayId, Task<String> task) throws Exception {
        FeedStore s = requireStore();
        Optional<FeedStore.ReplayRow> opt = s.findReplay(replayId);
        if (opt.isEmpty() || opt.get().state() != ReplayStatus.State.RUNNING) {
            return Decision.success();
        }
        FeedStore.ReplayRow row = opt.get();
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Bounded<?, ?> rawBounded)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not implement Bounded");
        }
        Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;

        C current = source.cursors().decode(row.currentCursor());
        C to = source.cursors().decode(row.toCursor());
        if (bounded.compare(row.partition(), current, to) >= 0) {
            task.onCommit(conn -> s.advanceReplay(conn, replayId, row.version(), row.currentCursor(), 0, true, clock.instant()));
            return Decision.success();
        }

        Page<E, C> page = source.read(row.partition(), current, feed.pageSize());
        List<E> inBounds = new ArrayList<>(page.entries().size());
        boolean hitEnd = false;

        for (E entry : page.entries()) {
            C after = bounded.after(row.partition(), entry);
            if (bounded.compare(row.partition(), after, to) <= 0) {
                inBounds.add(entry);
            } else {
                hitEnd = true;
                break;
            }
        }

        // Without hitting the end, every entry of the page is in bounds, so the replay moves to the
        // page's next cursor (which can move past skipped records, such as Kafka transaction
        // markers, even on an empty page), capped at the end of the range.
        C nextCursor = hitEnd || bounded.compare(row.partition(), page.next(), to) >= 0 ? to : page.next();
        boolean progressed = bounded.compare(row.partition(), nextCursor, current) > 0;

        // An empty read is not the end of the range: a source can return nothing for a while
        // (a slow first fetch, say). Finish early only when the source is caught up, so the range
        // reaches past what the source holds.
        boolean finished = bounded.compare(row.partition(), nextCursor, to) >= 0
            || (!progressed && caughtUp(source, row.partition(), current, page));

        String nextText = encodeChecked(source.cursors(), nextCursor);
        List<E> accepted = feed.applyFilter(inBounds);

        for (TaskDraft<?> draft : feed.routeEntries(accepted)) {
            task.push(tagReplayDraft(draft, replayId));
        }
        if (!finished) {
            TaskDraft.Builder<String> nextReplay = TaskDraft.builder(feed.topic(), REPLAY_LANE_PREFIX + replayId).coalesce();
            if (!progressed) {
                nextReplay.delay(feed.pollInterval());
            }
            task.push(nextReplay.build());
        }

        final long expectedVersion = row.version();
        final int acceptedCount = accepted.size();
        task.onCommit(conn -> {
            if (!accepted.isEmpty() && feed.hasWriters()) {
                try {
                    feed.writeDirect(accepted, conn);
                } catch (SQLException e) {
                    throw e;
                } catch (Exception e) {
                    throw new VardeException("Direct feed writer failed during replay " + replayId, e);
                }
            }
            if (!s.advanceReplay(conn, replayId, expectedVersion, nextText, acceptedCount, finished, clock.instant())) {
                throw new FeedChangedException("Replay changed concurrently: " + replayId);
            }
        });
        return Decision.success();
    }

    private static <T> TaskDraft<T> tagReplayDraft(TaskDraft<T> draft, String replayId) {
        TaskDraft.Builder<T> b = draft.toBuilder().header(REPLAY_HEADER, replayId);
        if (draft.dedupKey() != null) {
            b.dedupKey(replayId + ":" + draft.dedupKey());
        }
        return b.build();
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Marks the lane failing and retries the poll with the feed's backoff. */
    private Decision halt(Feed<?> feed, String lane, Exception cause, String detail) {
        log.error("Feed {}/{} halted: {}. The lane retries with backoff; deploy a fix, or call skipFailing(\"{}\") to reject it",
            feed.name(), lane, detail, feed.name(), cause);
        recordFailureQuietly(feed, lane, truncate(detail));
        return Decision.retry(cause);
    }

    private static String describe(Delivery<?, ?> d, Exception failure) {
        return (d.decoded() ? "delivery " + d.receipt() + " failed to filter or route: "
            : "delivery " + d.receipt() + " can't be decoded: ") + failure;
    }

    private static String describe(Exception e) {
        return truncate(e.toString());
    }

    private static String truncate(String text) {
        return text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH - 3) + "...";
    }

    /**
     * Ends an empty poll and schedules the next one after the poll interval. A {@code Decision.later}
     * would keep this task (already claimed), so the keeper's coalescing seed could not merge into
     * it and would add another poll task every keeper interval.
     */
    private static Decision pollAgainLater(Feed<?> feed, String partition, Task<String> task) {
        task.push(TaskDraft.builder(feed.topic(), partition).coalesce().delay(feed.pollInterval()).build());
        return Decision.success();
    }

    /**
     * Whether a read at {@code cursor} found the end of what the source holds: no entries behind
     * when the source reports {@link Lag}, otherwise a page that says there is no more.
     */
    @SuppressWarnings("unchecked")
    private static <E, C> boolean caughtUp(CursorSource<E, C> source, String partition, C cursor, Page<E, C> page) {
        if (source instanceof Lag<?> rawLag) {
            try {
                return ((Lag<C>) rawLag).behind(partition, cursor) == 0;
            } catch (Exception e) {
                log.debug("Failed to read lag of partition {}; assuming not caught up", partition, e);
                return false;
            }
        }
        return !page.more();
    }

    private void seedFeedPartitions(Feed<?> feed, Varde engine, FeedStore s, Instant now, boolean onlyMissing) {
        List<String> partitions = readPartitions(feed);
        Set<String> queued = onlyMissing ? queuedIdentifiers(engine, feed) : Set.of();
        for (String partition : partitions) {
            Feed.checkPartition(partition);
            if (feed.acknowledged()) {
                s.ensurePartition(feed.name(), partition, null, now);
            } else {
                Optional<FeedStore.PartitionRow> existing = s.findPartition(feed.name(), partition);
                if (existing.isEmpty()) {
                    String initial = encodeBeginning(feed, partition);
                    s.ensurePartition(feed.name(), partition, initial, now);
                }
            }
            FeedStore.PartitionRow row = s.findPartition(feed.name(), partition).orElse(null);
            if (row != null && !row.paused() && !queued.contains(partition)) {
                engine.push(TaskDraft.builder(feed.topic(), partition).coalesce().build());
            }
        }
    }

    /** Identifiers of the feed topic's tasks in any queue state: ready, scheduled, active or retrying. */
    private static Set<String> queuedIdentifiers(Varde engine, Feed<?> feed) {
        Set<String> identifiers = new HashSet<>();
        long after = 0;
        while (true) {
            List<VardeAdmin.QueuedTask> page = engine.admin().queuedTasks(feed.topic(), null, after, QUEUED_PAGE);
            for (VardeAdmin.QueuedTask t : page) {
                identifiers.add(t.identifier());
            }
            if (page.size() < QUEUED_PAGE) {
                return identifiers;
            }
            after = page.getLast().taskId();
        }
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

    private void startKeeper() {
        this.keeperThread = Thread.ofVirtual().name("varde-feed-keeper").start(this::runKeeperLoop);
    }

    private void runKeeperLoop() {
        while (!closed.get() && started.get()) {
            wakeLock.lock();
            try {
                wakeCond.await(keeperInterval.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                if (closed.get()) {
                    return;
                }
            } finally {
                wakeLock.unlock();
            }
            if (closed.get() || !started.get()) {
                return;
            }
            try {
                seedAllQuietly(true);
            } catch (RuntimeException e) {
                log.warn("Feed partition keeper failed; will retry next interval", e);
            }
        }
    }

    private static <E, R> void nackQuietly(AckSource<E, R> source, String lane, List<R> receipts, Throwable primary) {
        try {
            source.nack(lane, receipts);
        } catch (Throwable suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static <C> String encodeChecked(CursorCodec<C> codec, C cursor) {
        String encoded = codec.encode(cursor);
        if (encoded.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException(
                "Encoded cursor exceeds max length " + CursorCodec.MAX_LENGTH + " (" + encoded.length() + ")");
        }
        return encoded;
    }

    private static <E, C> void validateCursorText(Feed<E> feed, String text) {
        if (text.length() > CursorCodec.MAX_LENGTH) {
            throw new IllegalArgumentException("Cursor exceeds max length " + CursorCodec.MAX_LENGTH);
        }
        CursorSource<E, C> source = feed.cursorSource();
        source.cursors().decode(text);
    }

    private static <E, C> String encodeBeginning(Feed<E> feed, String partition) {
        CursorSource<E, C> source = feed.cursorSource();
        try {
            return encodeChecked(source.cursors(), source.beginning(partition));
        } catch (Exception e) {
            throw new VardeException("Failed to get beginning cursor for " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E, C> String encodeLatest(Feed<E> feed, String partition) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof SeeksToLatest<?> latest)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not support resetToLatest");
        }
        try {
            return encodeChecked(source.cursors(), ((SeeksToLatest<C>) latest).latest(partition));
        } catch (Exception e) {
            throw new VardeException("Failed to get latest cursor for " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E, C> String encodeAtTime(Feed<E> feed, String partition, Instant time) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof TimeSeekable<?> seekable)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not support seekToTime");
        }
        try {
            return encodeChecked(source.cursors(), ((TimeSeekable<C>) seekable).at(partition, time));
        } catch (Exception e) {
            throw new VardeException("Failed to resolve cursor at " + time + " for " + feed.name() + "/" + partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <E, C> void validateReplayBounds(Feed<E> feed, String partition, String fromText, String toText) {
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Bounded<?, ?> rawBounded)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not implement Bounded");
        }
        Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;
        C from = source.cursors().decode(fromText);
        C to = source.cursors().decode(toText);
        if (bounded.compare(partition, from, to) > 0) {
            throw new IllegalArgumentException("Replay fromCursor must be <= toCursor");
        }
    }

    @SuppressWarnings("unchecked")
    private static <E, C> @Nullable Long computeLag(Feed<E> feed, String partition, @Nullable String cursorText) {
        if (cursorText == null || feed.acknowledged()) {
            return null;
        }
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Lag<?> rawLag)) {
            return null;
        }
        try {
            C cursor = source.cursors().decode(cursorText);
            return ((Lag<C>) rawLag).behind(partition, cursor);
        } catch (Exception e) {
            log.debug("Failed to compute lag for {}/{}", feed.name(), partition, e);
            return null;
        }
    }

    private static List<String> readPartitions(Feed<?> feed) {
        try {
            return feed.source().partitions();
        } catch (Exception e) {
            throw new VardeException("Failed to list partitions for feed '" + feed.name() + "'", e);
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
