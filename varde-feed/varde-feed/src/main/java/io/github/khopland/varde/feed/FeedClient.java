package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Typed operator facade for a registered {@link FeedHandler}, obtained via
 * {@link VardeFeeds#of(Class)}.
 *
 * @param <E> feed entry type
 */
public final class FeedClient<E> {

    private final VardeFeeds feeds;
    private final String name;

    FeedClient(VardeFeeds feeds, String name) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.name = Objects.requireNonNull(name, "name");
    }

    /** Returns the persisted feed name. */
    public String name() {
        return name;
    }

    /** Pauses the entire feed. */
    public void pause() {
        feeds.pause(name);
    }

    /** Pauses the entire feed, recording an optional reason and actor. */
    public void pause(@Nullable String reason, @Nullable String pausedBy) {
        feeds.pause(name, reason, pausedBy);
    }

    /** Pauses a single partition of this feed. */
    public void pause(String partition) {
        feeds.pause(name, partition);
    }

    /** Pauses a single partition of this feed, recording an optional reason and actor. */
    public void pause(String partition, @Nullable String reason, @Nullable String pausedBy) {
        feeds.pause(name, partition, reason, pausedBy);
    }

    /** Resumes the entire feed. */
    public void resume() {
        feeds.resume(name);
    }

    /** Resumes a single partition of this feed. */
    public void resume(String partition) {
        feeds.resume(name, partition);
    }

    /** Marks all partitions of this feed as completed and stops polling them. */
    public void complete() {
        feeds.complete(name);
    }

    /** Marks {@code partition} as completed and stops polling it. */
    public void complete(String partition) {
        feeds.complete(name, partition);
    }

    /** Triggers an immediate poll across all partitions of this feed. */
    public void pollNow() {
        feeds.pollNow(name);
    }

    /** Triggers an immediate poll of {@code partition}. */
    public void pollNow(String partition) {
        feeds.pollNow(name, partition);
    }

    /** Moves {@code partition}'s cursor to {@code cursorText} and wakes it. */
    public void seek(String partition, String cursorText) {
        feeds.seek(name, partition, cursorText);
    }

    /** Moves {@code partition}'s cursor to the source's beginning and wakes it. */
    public void resetToBeginning(String partition) {
        feeds.resetToBeginning(name, partition);
    }

    /** Moves {@code partition}'s cursor to the source's latest position and wakes it. */
    public void resetToLatest(String partition) {
        feeds.resetToLatest(name, partition);
    }

    /** Moves {@code partition}'s cursor to {@code time} and wakes it. */
    public void seekToTime(String partition, Instant time) {
        feeds.seekToTime(name, partition, time);
    }

    /** Atomically moves every partition of this feed to {@code time} and wakes them. */
    public void seekToTime(Instant time) {
        feeds.seekToTime(name, time);
    }

    /** Allows the next failing delivery of an acknowledged feed to be rejected. */
    public void skipFailing() {
        feeds.skipFailing(name);
    }

    /** Allows the next {@code count} failing deliveries of an acknowledged feed to be rejected. */
    public void skipFailing(int count) {
        feeds.skipFailing(name, count);
    }

    /** Starts a bounded cursor-range replay on {@code partition}. */
    public String replay(String partition, String fromCursor, String toCursor) {
        return feeds.replay(name, partition, fromCursor, toCursor);
    }

    /** Starts a bounded time-range replay on {@code partition}. */
    public String replay(String partition, Instant fromTime, Instant toTime) {
        return feeds.replay(name, partition, fromTime, toTime);
    }

    /** Cancels a running replay on this feed. */
    public boolean cancelReplay(String replayId) {
        return feeds.cancelReplay(name, replayId);
    }

    /**
     * Publishes synthetic entries into the single partition through this feed's filter,
     * deduplication, and handler without advancing the stored cursor.
     */
    public int publish(List<E> entries) {
        return feeds.publish(name, entries);
    }

    /**
     * Publishes synthetic entries into {@code partition} through this feed's filter,
     * deduplication, and handler without advancing the stored cursor.
     */
    public int publish(String partition, List<E> entries) {
        return feeds.publish(name, partition, entries);
    }

    /** Read-only peek from the beginning cursor of {@code partition}. */
    public PeekPage<E> peekBeginning(String partition, int max) {
        return feeds.peekBeginning(name, partition, max);
    }

    /** Read-only peek from the latest cursor of {@code partition}. */
    public PeekPage<E> peekLatest(String partition, int max) {
        return feeds.peekLatest(name, partition, max);
    }

    /** Read-only peek from the current stored cursor of {@code partition}. */
    public PeekPage<E> peekCurrent(String partition, int max) {
        return feeds.peekCurrent(name, partition, max);
    }

    /** Read-only forward peek at {@code cursor} in {@code partition}. */
    public PeekPage<E> peekAt(String partition, String cursor, int max) {
        return feeds.peekAt(name, partition, cursor, max);
    }

    /** Read-only backward peek at {@code cursor} in {@code partition}. */
    public PeekPage<E> peekBackward(String partition, String cursor, int max) {
        return feeds.peekBackward(name, partition, cursor, max);
    }

    /**
     * Resets all current partitions of this feed to their initial cursors, clears persistent
     * deduplication keys, invokes {@link FeedHandler#onReset(String)}, unpauses the feed if paused,
     * and restarts polling.
     */
    public void resetAndRestart() {
        feeds.resetAndRestart(name);
    }

    /**
     * Resets {@code partition} to its initial cursor, clears persistent deduplication keys for
     * that partition, invokes {@link FeedHandler#onReset(String)}, unpauses it if paused, and
     * restarts polling.
     */
    public void resetAndRestart(String partition) {
        feeds.resetAndRestart(name, partition);
    }

    /** Clears all persisted deduplication keys for this feed. */
    public int clearDeduplicationKeys() {
        return feeds.clearDeduplicationKeys(name);
    }

    /** Clears persisted deduplication keys for {@code partition} of this feed. */
    public int clearDeduplicationKeys(String partition) {
        return feeds.clearDeduplicationKeys(name, partition);
    }

    /** Returns the current status of every tracked partition of this feed. */
    public List<PartitionStatus> status() {
        return feeds.status(name);
    }

    /** Returns the feed-level status snapshot including pause metadata and partitions. */
    public FeedStatus feedStatus() {
        return feeds.feedStatus(name);
    }

    /** Lists active replays of this feed. */
    public List<ReplayStatus> replays() {
        return feeds.replays(name);
    }

    /** Lists replays of this feed, optionally including finished ones. */
    public List<ReplayStatus> replays(boolean includeFinished) {
        return feeds.replays(name, includeFinished);
    }

    /** Returns the most recent operator/audit history entries for this feed. */
    public List<FeedHistoryEntry> history(int limit) {
        return feeds.history(name, limit);
    }

    @Override
    public String toString() {
        return "FeedClient[" + name + "]";
    }
}
