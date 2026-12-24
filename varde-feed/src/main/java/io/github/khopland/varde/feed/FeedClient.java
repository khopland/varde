package io.github.khopland.varde.feed;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Operates one feed: pausing, seeking, replaying, peeking, and reading its status and history. Get it from
 * {@link VardeFeeds#of(Class)}, or by name from {@link VardeFeeds#feed(String)}. What it does, it does to all partitions
 * of the feed, unless it is narrowed to one:
 *
 * <pre>{@code
 * feeds.of(OrdersFeed.class).pause("broker maintenance", "kari");
 * feeds.of(OrdersFeed.class).partition("eu").seek(Position.at(yesterday));
 * }</pre>
 *
 * <p>The methods throw {@link IllegalStateException} before the feeds have started.
 *
 * @param <E> feed entry type
 */
@Experimental
public final class FeedClient<E> {

    private final Feed<E> feed;
    private final VardeFeeds.Running feeds;
    private final FeedStore store;
    private final @Nullable String partition;

    FeedClient(Feed<E> feed, VardeFeeds.Running feeds, FeedStore store, @Nullable String partition) {
        this.feed = feed;
        this.feeds = feeds;
        this.store = store;
        this.partition = partition;
    }

    public String name() {
        return feed.name();
    }

    /** Operates one partition. Skipping, replays, status and history are still the whole feed's. */
    public FeedClient<E> partition(String partition) {
        return new FeedClient<>(feed, feeds, store, Feed.checkPartition(partition));
    }

    private List<String> partitions() {
        return partition != null ? List.of(partition) : feed.partitions();
    }

    /** The partition to read from. */
    private String one() {
        List<String> partitions = partitions();
        if (partitions.size() != 1) {
            throw new IllegalArgumentException("Feed '" + feed.name() + "' has " + partitions.size() + " partitions; choose one with partition(...)");
        }
        return partitions.getFirst();
    }

    private String locate(String partition, Position position) {
        FeedRow row = position.equals(Position.CURRENT) ? store.row(feed.name(), partition) : null;
        return row != null && row.cursor() != null ? row.cursor() : feed.locate(partition, position);
    }

    // -------------------------------------------------------------------------
    // Pausing and moving
    // -------------------------------------------------------------------------

    /** Stops reading until {@link #resume}, replays too. */
    public void pause() {
        pause(null, null);
    }

    public void pause(@Nullable String reason, @Nullable String pausedBy) {
        store.pause(feed.name(), partition, true, reason, pausedBy);
    }

    /** Reads on. A partition paused on its own stays paused when the feed is resumed. */
    public void resume() {
        store.pause(feed.name(), partition, false, null, null);
        pollNow();
    }

    /** Stops reading, for good unless it is sought. */
    public void complete() {
        store.complete(feed.name(), partition, "COMPLETE", null);
        VardeEngine.unrecordedAdmin(feeds.engine()).tasks(feeds.keeper().polls(feed, partition)).cancel();
    }

    /** Reads now, new partitions too, rather than after the poll interval or a retry's backoff. */
    public void pollNow() {
        feeds.keeper().pollNow(feed, partition, partitions());
    }

    /**
     * Goes on from {@code to}. {@link Position#BEGINNING} also forgets the deduplication keys, so what is read again is
     * handled again. A {@link FeedDirection#BACKWARD_THEN_FORWARD} feed reads forward from there, without finishing its
     * backward scan; {@link FeedDirection#BACKWARD} reads later bursts down to it.
     */
    public void seek(Position to) {
        move(partitions().stream().map(p -> feed.from(p, locate(p, to))).toList(), to.equals(Position.BEGINNING), "SEEK", to.toString());
    }

    /**
     * Starts over as if new: forgets the deduplication keys, calls {@link FeedHandler#onReset(String)}, and resumes what is
     * paused, each partition too when the whole feed is reset.
     */
    public void reset() {
        List<String> partitions = partitions();
        move(partitions.stream().map(feed::start).toList(), true, "RESET", feed.direction().startsBackward() ? "latest" : "beginning");
        partitions.forEach(feed::onReset);
        List<FeedRow> paused = store.rows(List.of(feed.name())).stream()
            .filter(row -> row.pausedAt() != null && !row.isReplay() && (partition == null || partition.equals(row.partition()))).toList();
        paused.forEach(row -> store.pause(feed.name(), row.isPartition() ? row.partition() : null, false, null, null));
        if (!paused.isEmpty()) {
            pollNow();
        }
    }

    private void move(List<FeedStore.Start> to, boolean forget, String action, String detail) {
        store.seek(feed.name(), partition, to, forget, action, detail);
        pollNow();
    }

    /** Forgets every entry seen, so that those read again are handled again. Returns how many keys there were. */
    public int clearDeduplicationKeys() {
        return store.clearKeys(feed.name(), partition, true);
    }

    // -------------------------------------------------------------------------
    // Entries
    // -------------------------------------------------------------------------

    /** Allows the next failing entry to be rejected, and reads on. */
    public void skipFailing() {
        skipFailing(1);
    }

    /** Allows the next {@code count} failing entries of the feed to be rejected, and reads on. */
    public void skipFailing(int count) {
        refuseRelay("skip nothing; seek past the failing event instead");
        if (count < 1) {
            throw new IllegalArgumentException("count must be >= 1, not " + count);
        }
        store.allowSkips(feed.name(), count);
        pollNow();
    }

    /**
     * Runs entries through the feed's filter, deduplication and handler as if its source had returned them, without
     * moving its position. To publish a feed of your own, see {@link PublishedFeed#append}.
     *
     * @return how many were handled
     */
    public int inject(List<E> entries) {
        refuseRelay("take no entries; append to the published feed instead");
        try {
            return entries.isEmpty() ? 0 : feeds.poller().inject(feed, one(), entries);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new VardeException("Failed to inject entries into " + feed.name(), e);
        }
    }

    private void refuseRelay(String why) {
        if (feed.isRelay()) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' sends a published feed to a sink. Such feeds " + why);
        }
    }

    /**
     * Reads the entries after {@code from} without handling them. A feed that reads backward from
     * {@link Position#CURRENT} is peeked at backward, and so is {@link Position#LATEST} if the source can.
     */
    public PeekPage<E> peek(Position from, int max) {
        String at = one();
        FeedRow row = store.row(feed.name(), at);
        boolean backward = from.equals(Position.CURRENT) ? feed.readsBackward(row != null && row.scanned())
            : from.equals(Position.LATEST) && feed.source().supports(ReverseCursorSource.class);
        return feed.peek(at, locate(at, from), max, backward);
    }

    /** Reads the entries before {@code from}, newest first, without handling them. */
    public PeekPage<E> peekBackward(Position from, int max) {
        String at = one();
        return feed.peek(at, locate(at, from), max, true);
    }

    // -------------------------------------------------------------------------
    // Replays
    // -------------------------------------------------------------------------

    /**
     * Reads part of a partition again, beside its own polls, pushing what it gives anew. It waits while the feed or the
     * partition is paused.
     *
     * @return the replay's id
     */
    public String replay(Position from, Position to) {
        String id = UUID.randomUUID().toString();
        String of = one();
        FeedStore.Start replay = feed.replay(id, of, locate(of, from), locate(of, to));
        // Together, so that no replay is left without a task
        try (FeedTx tx = new FeedTx(feeds.dataSource(), feeds.engine(), null, true)) {
            store.createReplay(tx.connection(), replay);
            tx.add(feed.poll(replay.partition(), Duration.ZERO));
            tx.push();
            tx.commit();
        } catch (SQLException e) {
            throw new VardeException("Failed to create a replay of " + feed.name() + "/" + of, e);
        }
        return id;
    }

    /** Stops a replay. False if there is none of that id, or it has ended. */
    public boolean cancelReplay(String replayId) {
        return store.complete(feed.name(), VardeFeeds.REPLAY_LANE_PREFIX + Objects.requireNonNull(replayId, "replayId"),
            "REPLAY_CANCEL", replayId);
    }

    /** The replays that run and those that ended in the last 30 days, newest first. */
    public List<ReplayStatus> replays() {
        return store.rows(List.of(feed.name())).stream().filter(FeedRow::isReplay).map(FeedRow::replay)
            .sorted(Comparator.comparing(ReplayStatus::createdAt).reversed()).toList();
    }

    // -------------------------------------------------------------------------
    // Status and history
    // -------------------------------------------------------------------------

    /** The feed and its partitions as they are now. A lag that the source takes more than five seconds to tell is unknown. */
    public FeedStatus status() {
        return Feed.statuses(List.of(feed), store.rows(List.of(feed.name())), Feed.LAG_TIMEOUT).getFirst();
    }

    /** The latest of the last 100 actions on this feed, newest first. */
    public List<FeedHistoryEntry> history(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be >= 1, not " + limit);
        }
        return store.history(feed.name(), limit);
    }

    @Override
    public String toString() {
        return "FeedClient[" + feed.name() + (partition != null ? "/" + partition : "") + "]";
    }
}
