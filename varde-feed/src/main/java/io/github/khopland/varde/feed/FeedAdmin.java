package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.ExtensionJdbc;
import io.github.khopland.varde.engine.QueryTimeouts;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.PartitionedSource;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

/**
 * Operator API for inspecting and steering feeds, obtained via {@link VardeFeeds#admin()}: pausing, seeking,
 * replaying, peeking and reading their status and history. Every method takes the name of a registered feed and
 * throws {@link IllegalArgumentException} for an unknown one, and {@link IllegalStateException} before the feeds
 * have started. {@link VardeFeeds#of(Class)} gives the same actions bound to one feed.
 */
public final class FeedAdmin {

    private final VardeFeeds feeds;
    private final @Nullable Duration queryTimeout;

    FeedAdmin(VardeFeeds feeds) {
        this(feeds, null);
    }

    private FeedAdmin(VardeFeeds feeds, @Nullable Duration queryTimeout) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.queryTimeout = queryTimeout;
    }

    /**
     * This API with a limit on how long each of its statements may run, rounded up to whole seconds; one
     * that takes longer fails with a {@link VardeException}. For callers that shouldn't wait on a slow
     * query, or keep the database busy with it, such as a dashboard or a metrics scrape. It covers the
     * statements on feed tables and the task queue; reading a feed's source, as peeking does, is up to the source.
     */
    public FeedAdmin withQueryTimeout(Duration timeout) {
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("A query timeout must be positive, not " + timeout);
        }
        return new FeedAdmin(feeds, timeout);
    }

    private FeedStore store() {
        FeedStore store = feeds.requireStore();
        return queryTimeout == null ? store : store.withQueryTimeout(queryTimeout);
    }

    private Varde engine() {
        return feeds.requireVarde();
    }

    private VardeAdmin engineAdmin() {
        VardeAdmin admin = engine().admin();
        return queryTimeout == null ? admin : admin.withQueryTimeout(queryTimeout);
    }

    private DataSource dataSource() {
        DataSource ds = feeds.requireDataSource();
        return queryTimeout == null ? ds : QueryTimeouts.wrap(ds, queryTimeout);
    }

    private Instant now() {
        return feeds.clock().instant();
    }

    // -------------------------------------------------------------------------
    // Pause, resume and complete
    // -------------------------------------------------------------------------

    public void pause(String feedName) {
        pause(feedName, (String) null, (String) null);
    }

    public void pause(String feedName, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = feeds.requireFeed(feedName);
        store().setPaused(feed.name(), null, true, reason, pausedBy, now());
    }

    public void pause(String feedName, String partition) {
        pause(feedName, partition, null, null);
    }

    public void pause(String feedName, String partition, @Nullable String reason, @Nullable String pausedBy) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        store().setPaused(feed.name(), partition, true, reason, pausedBy, now());
    }

    public void resume(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        FeedStore s = store();
        s.setPaused(feed.name(), null, false, null, null, now());
        feeds.keeper().seedFeedPartitions(feed, engine(), s, now(), false);
        pollNow(feedName);
    }

    public void resume(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        FeedStore s = store();
        s.setPaused(feed.name(), partition, false, null, null, now());
        FeedStore.PartitionRow row = s.findPartition(feed.name(), partition).orElse(null);
        if (row == null || !row.completed()) {
            engine().push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
            pollNow(feedName, partition);
        }
    }

    public void complete(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        store().markCompleted(feed.name(), null, now());
        engineAdmin().cancel(VardeAdmin.Selector.builder(feed.topicName()).limit(10_000).build());
    }

    public void complete(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        store().markCompleted(feed.name(), partition, now());
        engine().cancelPending(feed.topicName(), partition);
    }

    // -------------------------------------------------------------------------
    // Seeking and resetting
    // -------------------------------------------------------------------------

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

    /** Moves the partition's cursor to {@code cursor}, as an operator action named {@code action} in its history. */
    private void seekTo(Feed<?> feed, String partition, String cursor, boolean clearDedupKeys, String action) {
        store().seekPartition(feed.name(), partition, cursor, null,
            lowerOnSeek(feed, cursor), null, initialScanDoneOnSeek(feed), clearDedupKeys, action, now());
        wakePartition(feed, partition);
    }

    /**
     * Moves the partition's cursor. A {@link FeedDirection#BACKWARD_THEN_FORWARD} feed reads forward from
     * it, without finishing its backward scan; a continuous {@link FeedDirection#BACKWARD} feed treats it
     * as its new high-water mark and scans future bursts down to it.
     */
    public void seek(String feedName, String partition, String cursorText) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        seekTo(feed, partition, cursorText, false, "SEEK");
    }

    /**
     * Moves the partition's cursor as an operator request names it: to {@code cursorText} if given, else
     * to {@code time}, else to {@code position} ({@code beginning} or {@code latest}). Blank text counts as
     * absent. This is what the starter's admin endpoints and the dashboard call.
     *
     * @throws IllegalArgumentException if none is given, or the position is unknown
     */
    public void seek(
        String feedName,
        String partition,
        @Nullable String cursorText,
        @Nullable Instant time,
        @Nullable String position
    ) {
        if (cursorText != null && !cursorText.isBlank()) {
            seek(feedName, partition, cursorText);
        } else if (time != null) {
            seekToTime(feedName, partition, time);
        } else if (position != null && !position.isBlank()) {
            switch (position.trim().toLowerCase(Locale.ROOT)) {
                case "beginning" -> resetToBeginning(feedName, partition);
                case "latest" -> resetToLatest(feedName, partition);
                default -> throw new IllegalArgumentException(
                    "position must be 'beginning' or 'latest', not '" + position + "'");
            }
        } else {
            throw new IllegalArgumentException("One of cursor, time, or position is required");
        }
    }

    public void resetToBeginning(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        seekTo(feed, partition, FeedCursors.encodeBeginning(feed, partition), true, "RESET_BEGINNING");
    }

    public void resetToLatest(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        seekTo(feed, partition, FeedCursors.encodeLatest(feed, partition), false, "RESET_LATEST");
    }

    public void seekToTime(String feedName, String partition, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        seekTo(feed, partition, FeedCursors.encodeAtTime(feed, partition, time), false, "SEEK_TIME");
    }

    public void seekToTime(String feedName, Instant time) {
        Objects.requireNonNull(time, "time");
        Feed<?> feed = feeds.requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            String cursor = FeedCursors.encodeAtTime(feed, p, time);
            seeks.add(new FeedStore.PartitionSeek(
                p, cursor, null, lowerOnSeek(feed, cursor), null, initialScanDoneOnSeek(feed)));
        }
        store().seekAllPartitions(feed.name(), seeks, false, "SEEK_TIME_ALL", time.toString(), now());
        for (String p : partitions) {
            wakePartition(feed, p);
        }
    }

    public void resetAndRestart(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        List<String> partitions = FeedCursors.readPartitions(feed);
        List<FeedStore.PartitionSeek> seeks = new ArrayList<>(partitions.size());
        for (String p : partitions) {
            Feed.checkPartition(p);
            String initial = FeedCursors.encodeInitial(feed, p);
            String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
            String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
            seeks.add(new FeedStore.PartitionSeek(p, initial, forward, null, upper, false));
        }
        FeedStore s = store();
        Instant now = now();
        if (!seeks.isEmpty()) {
            s.seekAllPartitions(feed.name(), seeks, true, "RESET_RESTART",
                feed.direction().startsBackward() ? "latest" : "beginning", now);
        } else {
            s.clearRunSeenKeys(feed.name(), null);
            s.clearSeenKeys(feed.name(), null);
        }
        runResetHooks(feed, partitions);
        Optional<FeedStore.FeedRow> feedRow = s.findFeed(feed.name());
        if (feedRow.isPresent() && feedRow.get().paused()) {
            s.setPaused(feed.name(), null, false, null, null, now);
        }
        for (String p : partitions) {
            wakePartition(feed, p);
        }
    }

    public void resetAndRestart(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        String initial = FeedCursors.encodeInitial(feed, partition);
        String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
        String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
        FeedStore s = store();
        Instant now = now();
        s.seekPartition(feed.name(), partition, initial, forward, null, upper, false, true, "RESET_RESTART", now);
        runResetHooks(feed, List.of(partition));
        s.findPartition(feed.name(), partition)
            .filter(FeedStore.PartitionRow::partitionPaused)
            .ifPresent(_row -> s.setPaused(feed.name(), partition, false, null, null, now));
        wakePartition(feed, partition);
    }

    private static void runResetHooks(Feed<?> feed, List<String> partitions) {
        feed.runResetHooks(partitions);
        if (feed.source() instanceof PartitionedSource<?, ?, ?> ps) {
            ps.fireResetHooks(partitions);
        }
    }

    public int clearDeduplicationKeys(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        FeedStore s = store();
        return s.clearSeenKeys(feed.name(), null) + s.clearRunSeenKeys(feed.name(), null);
    }

    public int clearDeduplicationKeys(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        FeedStore s = store();
        return s.clearSeenKeys(feed.name(), partition) + s.clearRunSeenKeys(feed.name(), partition);
    }

    // -------------------------------------------------------------------------
    // Polling, skipping and injecting
    // -------------------------------------------------------------------------

    public void skipFailing(String feedName) {
        skipFailing(feedName, 1);
    }

    public void skipFailing(String feedName, int count) {
        Feed<?> feed = feeds.requireFeed(feedName);
        if (feed.isRelay()) {
            throw new UnsupportedOperationException(
                "Feed '" + feed.name() + "' relays a published feed to a sink; seek past the failing entry instead");
        }
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1, not " + count);
        }
        store().addSkipFailing(feed.name(), count, now());
        pollNow(feedName);
    }

    public void pollNow(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        engineAdmin().runNow(VardeAdmin.Selector.builder(feed.topicName()).limit(10_000).build());
    }

    public void pollNow(String feedName, String partition) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        wakePartition(feed, partition);
    }

    private void wakePartition(Feed<?> feed, String partition) {
        wake(engine(), engineAdmin(), feed, partition);
    }

    /** Runs the partition's poll now, or pushes one if it has none. */
    static void wake(Varde engine, VardeAdmin admin, Feed<?> feed, String partition) {
        int woke = admin.runNow(VardeAdmin.Selector.builder(feed.topicName()).identifier(partition).limit(100).build());
        if (woke == 0) {
            engine.push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
        }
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
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(entries, "entries");
        if (feed.isRelay()) {
            throw new UnsupportedOperationException(
                "Feed '" + feedName + "' sends a published feed to a sink; append to the published feed instead");
        }
        if (entries.isEmpty()) {
            return 0;
        }
        String failure = "Failed to inject synthetic entries to " + feed.name() + "/" + partition;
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
            FeedStore s = store();
            Varde engine = engine();
            try (Connection conn = dataSource().getConnection()) {
                Varde.Pusher pusher = engine.on(conn);
                int injected = ExtensionJdbc.inTransactionChecked(conn, c -> {
                    Instant now = now();
                    List<E> unseen = feed.dedupScope() == DedupScope.RUN
                        ? FeedPoller.deduplicateInMemory(feed, accepted, Set.of(), new LinkedHashSet<>())
                        : FeedPoller.deduplicate(s, c, feed, partition, accepted, now);
                    if (!unseen.isEmpty()) {
                        List<TaskDraft<?>> drafts = new ArrayList<>();
                        feed.processPage(unseen, new FeedContext(partition, c, drafts));
                        for (TaskDraft<?> draft : drafts) {
                            pusher.push(draft);
                        }
                        s.recordInjected(c, feed.name(), partition, unseen.size(), now);
                    }
                    return unseen.size();
                });
                pusher.afterCommit();
                return injected;
            } catch (Exception e) {
                throw FeedStore.wrap(e, failure);
            }
        } finally {
            FeedPoller.restoreMdc(FeedPoller.MDC_FEED, prevFeed);
            FeedPoller.restoreMdc(FeedPoller.MDC_PARTITION, prevPartition);
        }
    }

    // -------------------------------------------------------------------------
    // Peeking
    // -------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekBeginning(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        return FeedCursors.peekForward(feed, partition, FeedCursors.encodeBeginning(feed, partition), max);
    }

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekLatest(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        String latest = FeedCursors.encodeLatest(feed, partition);
        if (feed.source() instanceof ReverseCursorSource<?, ?>) {
            return FeedCursors.peekBackward(feed, partition, latest, max);
        }
        return FeedCursors.peekForward(feed, partition, latest, max);
    }

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekCurrent(String feedName, String partition, int max) {
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Optional<FeedStore.PartitionRow> row = store().findPartition(feed.name(), partition);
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
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        return FeedCursors.peekForward(feed, partition, cursorText, max);
    }

    @SuppressWarnings("unchecked")
    public <E> PeekPage<E> peekBackward(String feedName, String partition, String cursorText, int max) {
        Feed<E> feed = (Feed<E>) feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(cursorText, "cursorText");
        FeedCursors.validateCursorText(feed, cursorText);
        return FeedCursors.peekBackward(feed, partition, cursorText, max);
    }

    /**
     * Peeks as an operator request names it: from {@code cursorText} if given (backward if asked), else
     * from {@code from}, one of {@code current} (the default), {@code beginning} or {@code latest}. Blank
     * text counts as absent.
     *
     * @throws IllegalArgumentException if {@code from} is unknown
     */
    public PeekPage<?> peek(
        String feedName,
        String partition,
        @Nullable String from,
        @Nullable String cursorText,
        int max,
        boolean backward
    ) {
        if (cursorText != null && !cursorText.isBlank()) {
            return backward
                ? peekBackward(feedName, partition, cursorText, max)
                : peekAt(feedName, partition, cursorText, max);
        }
        String mode = (from != null && !from.isBlank()) ? from.trim().toLowerCase(Locale.ROOT) : "current";
        return switch (mode) {
            case "beginning" -> peekBeginning(feedName, partition, max);
            case "latest" -> peekLatest(feedName, partition, max);
            case "current" -> peekCurrent(feedName, partition, max);
            default -> throw new IllegalArgumentException(
                "from must be 'current', 'beginning', or 'latest', not '" + from + "'");
        };
    }

    // -------------------------------------------------------------------------
    // Replays
    // -------------------------------------------------------------------------

    /**
     * Reads part of a partition again, beside its own polls, pushing what it gives anew. It waits while the
     * feed or the partition is paused.
     *
     * @return the replay's id
     */
    public String replay(String feedName, String partition, String fromCursor, String toCursor) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        Objects.requireNonNull(fromCursor, "fromCursor");
        Objects.requireNonNull(toCursor, "toCursor");
        FeedCursors.validateReplayBounds(feed, partition, fromCursor, toCursor);
        if (feed.isRelay() && Long.parseLong(fromCursor) < Long.parseLong(FeedCursors.encodeBeginning(feed, partition))) {
            throw new IllegalArgumentException("Events after " + fromCursor + " were deleted by the published feed's retention;"
                + " the oldest cursor left is " + FeedCursors.encodeBeginning(feed, partition));
        }
        String id = UUID.randomUUID().toString();
        FeedStore s = store();
        Varde engine = engine();
        // Together, so no replay is left running without a task that runs it.
        try (Connection conn = dataSource().getConnection()) {
            Varde.Pusher pusher = engine.on(conn);
            ExtensionJdbc.inTransaction(conn, c -> {
                s.createReplay(c, id, feed.name(), partition, fromCursor, toCursor, now());
                pusher.push(VardeFeeds.replayPoll(feed, id));
                return true;
            });
            pusher.afterCommit();
        } catch (Exception e) {
            throw FeedStore.wrap(e, "Failed to create replay " + id);
        }
        return id;
    }

    public String replay(String feedName, String partition, Instant fromTime, Instant toTime) {
        Objects.requireNonNull(fromTime, "fromTime");
        Objects.requireNonNull(toTime, "toTime");
        Feed<?> feed = feeds.requireFeed(feedName);
        Feed.checkPartition(partition);
        String from = FeedCursors.encodeAtTime(feed, partition, fromTime);
        String to = FeedCursors.encodeAtTime(feed, partition, toTime);
        return replay(feedName, partition, from, to);
    }

    /**
     * Starts a replay as an operator request names it: between two cursors if both are given, else between
     * two times. Blank text counts as absent.
     *
     * @return the replay's id
     * @throws IllegalArgumentException if the partition is missing, or neither pair is complete
     */
    public String replay(
        String feedName,
        @Nullable String partition,
        @Nullable String fromCursor,
        @Nullable String toCursor,
        @Nullable Instant fromTime,
        @Nullable Instant toTime
    ) {
        if (partition == null || partition.isBlank()) {
            throw new IllegalArgumentException("partition is required");
        }
        if (fromCursor != null && !fromCursor.isBlank() && toCursor != null && !toCursor.isBlank()) {
            return replay(feedName, partition, fromCursor, toCursor);
        }
        if (fromTime != null && toTime != null) {
            return replay(feedName, partition, fromTime, toTime);
        }
        throw new IllegalArgumentException("Either (fromCursor, toCursor) or (fromTime, toTime) must be provided");
    }

    public boolean cancelReplay(String feedName, String replayId) {
        Feed<?> feed = feeds.requireFeed(feedName);
        Objects.requireNonNull(replayId, "replayId");
        return store().cancelReplay(feed.name(), replayId, now());
    }

    public List<ReplayStatus> replays(String feedName) {
        return replays(feedName, false);
    }

    public List<ReplayStatus> replays(String feedName, boolean includeFinished) {
        Feed<?> feed = feeds.requireFeed(feedName);
        return store().listReplays(feed.name(), includeFinished);
    }

    // -------------------------------------------------------------------------
    // Status and history
    // -------------------------------------------------------------------------

    /**
     * The database's current time, moved by the engine's simulated clock offset like the rest of Varde's time. The
     * clock to measure the age of feed timestamps such as {@link PartitionStatus#lastMovedAt()} against, shared by
     * every node, unlike each JVM's own clock.
     */
    public Instant databaseNow() {
        return store().databaseNow(feeds.clockOffset());
    }

    public List<PartitionStatus> status(String feedName) {
        Feed<?> feed = feeds.requireFeed(feedName);
        return status(feed, store());
    }

    private static List<PartitionStatus> status(Feed<?> feed, FeedStore store) {
        List<FeedStore.PartitionRow> rows = store.listPartitions(feed.name());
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
        Feed<?> feed = feeds.requireFeed(feedName);
        FeedStore s = store();
        Optional<FeedStore.FeedRow> row = s.findFeed(feed.name());
        return new FeedStatus(
            feed.name(),
            row.map(FeedStore.FeedRow::paused).orElse(false),
            row.map(FeedStore.FeedRow::pausedAt).orElse(null),
            row.map(FeedStore.FeedRow::pausedReason).orElse(null),
            row.map(FeedStore.FeedRow::pausedBy).orElse(null),
            feed.direction(),
            feed.hasDeduplication(),
            status(feed, s)
        );
    }

    /** {@link #feedStatus} of every registered feed, in registration order. */
    public List<FeedStatus> feedStatuses() {
        List<Feed<?>> current = feeds.feeds();
        List<FeedStatus> out = new ArrayList<>(current.size());
        for (Feed<?> f : current) {
            out.add(feedStatus(f.name()));
        }
        return out;
    }

    public List<FeedHistoryEntry> history(String feedName, int limit) {
        Feed<?> feed = feeds.requireFeed(feedName);
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return store().history(feed.name(), limit);
    }
}
