package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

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

    /** Pauses a single partition of this feed. */
    public void pause(String partition) {
        feeds.pause(feed.name(), partition);
    }

    /** Resumes the entire feed. */
    public void resume() {
        feeds.resume(feed.name());
    }

    /** Resumes a single partition of this feed. */
    public void resume(String partition) {
        feeds.resume(feed.name(), partition);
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
     * Resets all current partitions of this feed to their beginning cursors, executes any
     * configured {@code onReset} callbacks, unpauses the feed if paused, and restarts polling.
     */
    public void resetAndRestart() {
        feeds.resetAndRestart(feed.name());
    }

    /**
     * Resets {@code partition} to its beginning cursor, executes any configured {@code onReset}
     * callbacks for that partition, unpauses it if paused, and restarts polling.
     */
    public void resetAndRestart(String partition) {
        feeds.resetAndRestart(feed.name(), partition);
    }

    /** Returns the current status of every tracked partition of this feed. */
    public List<PartitionStatus> status() {
        return feeds.status(feed.name());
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
