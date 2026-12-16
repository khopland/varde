package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jspecify.annotations.Nullable;

import io.github.khopland.varde.VardeBinding;

/**
 * Lifecycle handle for a {@link Feed} mounted on {@link VardeFeeds}.
 *
 * <p>Implements {@link VardeBinding} ({@link AutoCloseable}): closing or calling {@link #unmount()}
 * gracefully stops and unmounts this feed's worker(s) and closes its source without affecting other
 * mounted feeds.
 *
 * @param <E> feed entry type
 */
public final class FeedHandle<E> implements VardeBinding {

    private final VardeFeeds feeds;
    private final Feed<E> feed;
    private final AtomicBoolean unmounted = new AtomicBoolean();

    FeedHandle(VardeFeeds feeds, Feed<E> feed) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.feed = Objects.requireNonNull(feed, "feed");
    }

    /** Returns the feed name. */
    public String name() {
        return feed.name();
    }

    /** Returns the mounted {@link Feed} declaration. */
    public Feed<E> feed() {
        return feed;
    }

    /** Returns {@code true} if this handle has not been unmounted and the feed is still registered. */
    public boolean isMounted() {
        return !unmounted.get() && feeds.isMounted(feed.name());
    }

    /** Pauses the entire feed. */
    public void pause() {
        feeds.pause(feed.name());
    }

    /** Pauses the entire feed, recording an optional reason and actor. */
    public void pause(@Nullable String reason, @Nullable String pausedBy) {
        feeds.pause(feed.name(), reason, pausedBy);
    }

    /** Pauses a single partition of this feed. */
    public void pause(String partition) {
        feeds.pause(feed.name(), partition);
    }

    /** Pauses a single partition of this feed, recording an optional reason and actor. */
    public void pause(String partition, @Nullable String reason, @Nullable String pausedBy) {
        feeds.pause(feed.name(), partition, reason, pausedBy);
    }

    /** Resumes the entire feed. */
    public void resume() {
        feeds.resume(feed.name());
    }

    /** Resumes a single partition of this feed. */
    public void resume(String partition) {
        feeds.resume(feed.name(), partition);
    }

    /** Marks all partitions of this feed as completed and stops polling them. */
    public void complete() {
        feeds.complete(feed.name());
    }

    /** Marks {@code partition} as completed and stops polling it. */
    public void complete(String partition) {
        feeds.complete(feed.name(), partition);
    }

    /** Triggers an immediate poll across all partitions of this feed. */
    public void pollNow() {
        feeds.pollNow(feed.name());
    }

    /** Triggers an immediate poll of {@code partition}. */
    public void pollNow(String partition) {
        feeds.pollNow(feed.name(), partition);
    }

    /**
     * Publishes synthetic entries into the single partition through this feed's filter,
     * deduplication, direct writers, and task routes without advancing the stored cursor.
     */
    public int publish(List<E> entries) {
        return feeds.publish(feed.name(), entries);
    }

    /**
     * Publishes synthetic entries into {@code partition} through this feed's filter,
     * deduplication, direct writers, and task routes without advancing the stored cursor.
     */
    public int publish(String partition, List<E> entries) {
        return feeds.publish(feed.name(), partition, entries);
    }

    /** Read-only peek from the beginning cursor of {@code partition}. */
    public PeekPage<E> peekBeginning(String partition, int max) {
        return feeds.peekBeginning(feed.name(), partition, max);
    }

    /** Read-only peek from the latest cursor of {@code partition}. */
    public PeekPage<E> peekLatest(String partition, int max) {
        return feeds.peekLatest(feed.name(), partition, max);
    }

    /** Read-only peek from the current stored cursor of {@code partition}. */
    public PeekPage<E> peekCurrent(String partition, int max) {
        return feeds.peekCurrent(feed.name(), partition, max);
    }

    /** Read-only forward peek at {@code cursor} in {@code partition}. */
    public PeekPage<E> peekAt(String partition, String cursor, int max) {
        return feeds.peekAt(feed.name(), partition, cursor, max);
    }

    /** Read-only backward peek at {@code cursor} in {@code partition}. */
    public PeekPage<E> peekBackward(String partition, String cursor, int max) {
        return feeds.peekBackward(feed.name(), partition, cursor, max);
    }

    /**
     * Resets all current partitions of this feed to their initial cursors, clears persistent
     * deduplication keys, executes any configured {@code onReset} callbacks, unpauses the feed if
     * paused, and restarts polling.
     */
    public void resetAndRestart() {
        feeds.resetAndRestart(feed.name());
    }

    /**
     * Resets {@code partition} to its initial cursor, clears persistent deduplication keys for
     * that partition, executes any configured {@code onReset} callbacks for that partition,
     * unpauses it if paused, and restarts polling.
     */
    public void resetAndRestart(String partition) {
        feeds.resetAndRestart(feed.name(), partition);
    }

    /** Returns the current status of every tracked partition of this feed. */
    public List<PartitionStatus> status() {
        return feeds.status(feed.name());
    }

    /** Returns the feed-level status snapshot including pause metadata and partitions. */
    public FeedStatus feedStatus() {
        return feeds.feedStatus(feed.name());
    }

    /**
     * Gracefully unmounts this feed from {@link VardeFeeds} and closes its source without stopping
     * other feeds. Idempotent.
     */
    public void unmount() {
        if (unmounted.compareAndSet(false, true)) {
            feeds.unmount(feed.name());
        }
    }

    /** Equivalent to {@link #unmount()}. */
    @Override
    public void close() {
        unmount();
    }

    @Override
    public String toString() {
        return "FeedHandle[" + feed.name() + "]";
    }
}
