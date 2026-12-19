package io.github.khopland.varde.feed;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Seeds poll tasks for feed partitions and periodically discovers new partitions on a virtual thread. */
final class FeedPartitionKeeper {

    private static final int QUEUED_PAGE = 500;
    private static final Logger log = LoggerFactory.getLogger(FeedPartitionKeeper.class);

    private final Supplier<Collection<Feed<?>>> feedsSupplier;
    private final Duration keeperInterval;
    private final BooleanSupplier running;
    private final Supplier<Varde> vardeSupplier;
    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;
    private final Runnable housekeeping;

    private final ReentrantLock wakeLock = new ReentrantLock();
    private final Condition wakeCond = wakeLock.newCondition();
    private volatile @Nullable Thread keeperThread;

    FeedPartitionKeeper(
        Supplier<Collection<Feed<?>>> feedsSupplier,
        Duration keeperInterval,
        BooleanSupplier running,
        Supplier<Varde> vardeSupplier,
        Supplier<FeedStore> storeSupplier,
        Supplier<InstantSource> clockSupplier,
        Runnable housekeeping
    ) {
        this.feedsSupplier = feedsSupplier;
        this.keeperInterval = keeperInterval;
        this.running = running;
        this.vardeSupplier = vardeSupplier;
        this.storeSupplier = storeSupplier;
        this.clockSupplier = clockSupplier;
        this.housekeeping = housekeeping;
    }

    void start() {
        this.keeperThread = Thread.ofVirtual().name("varde-feed-keeper").start(this::runLoop);
    }

    void stop() {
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
    }

    void seedAllOrThrow() {
        Varde engine = vardeSupplier.get();
        FeedStore store = storeSupplier.get();
        Instant now = clockSupplier.get().instant();
        @Nullable RuntimeException failure = null;
        for (Feed<?> feed : feedsSupplier.get()) {
            try {
                seedFeedPartitions(feed, engine, store, now, false);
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
    void seedAllQuietly(boolean onlyMissing) {
        Varde engine = vardeSupplier.get();
        FeedStore store = storeSupplier.get();
        Instant now = clockSupplier.get().instant();
        for (Feed<?> feed : feedsSupplier.get()) {
            try {
                seedFeedPartitions(feed, engine, store, now, onlyMissing);
            } catch (RuntimeException e) {
                log.warn("Failed to seed partitions of feed '{}'; the keeper retries in {}", feed.name(), keeperInterval, e);
            }
        }
    }

    void seedFeedPartitionsQuietly(Feed<?> feed, boolean onlyMissing) {
        Varde engine = vardeSupplier.get();
        FeedStore store = storeSupplier.get();
        Instant now = clockSupplier.get().instant();
        try {
            seedFeedPartitions(feed, engine, store, now, onlyMissing);
        } catch (RuntimeException e) {
            log.warn("Failed to seed partitions of feed '{}'; the keeper retries in {}", feed.name(), keeperInterval, e);
        }
    }

    void seedPartitions(Feed<?> feed, Collection<String> partitions, Varde engine, FeedStore store, Instant now, boolean onlyMissing) {
        Set<String> queued = onlyMissing ? queuedIdentifiers(engine, feed) : Set.of();
        for (String partition : partitions) {
            seedSinglePartition(feed, partition, engine, store, now, queued);
        }
    }

    void seedFeedPartitions(Feed<?> feed, Varde engine, FeedStore store, Instant now, boolean onlyMissing) {
        List<String> partitions = FeedCursors.readPartitions(feed);
        seedPartitions(feed, partitions, engine, store, now, onlyMissing);
        seedReplays(feed, engine, store);
    }

    /** Pushes a poll for each running replay that has no task, as when its task was cancelled or dead-lettered. */
    private static void seedReplays(Feed<?> feed, Varde engine, FeedStore store) {
        if (feed.acknowledged()) {
            return;
        }
        List<ReplayStatus> running = store.listReplays(feed.name(), false);
        if (running.isEmpty()) {
            return;
        }
        Set<String> queued = queuedIdentifiers(engine, feed);
        for (ReplayStatus replay : running) {
            if (!queued.contains(VardeFeeds.REPLAY_LANE_PREFIX + replay.id())) {
                engine.push(VardeFeeds.replayPoll(feed, replay.id()));
            }
        }
    }

    private void seedSinglePartition(
        Feed<?> feed,
        String partition,
        Varde engine,
        FeedStore store,
        Instant now,
        Set<String> queued
    ) {
        Feed.checkPartition(partition);
        if (feed.acknowledged()) {
            store.ensurePartition(feed.name(), partition, null, now);
        } else {
            Optional<FeedStore.PartitionRow> existing = store.findPartition(feed.name(), partition);
            if (existing.isEmpty()) {
                String initial = FeedCursors.encodeInitial(feed, partition);
                String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
                String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
                store.ensurePartition(feed.name(), partition, initial, forward, null, upper, now);
            }
        }
        FeedStore.PartitionRow row = store.findPartition(feed.name(), partition).orElse(null);
        if (row != null && !row.paused() && !row.completed() && !queued.contains(partition)) {
            engine.push(TaskDraft.builderInternal(feed.topicName(), FeedPoller.STRING_TYPE, partition).coalesce().build());
        }
    }

    private void runLoop() {
        while (running.getAsBoolean()) {
            wakeLock.lock();
            try {
                wakeCond.await(keeperInterval.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                if (!running.getAsBoolean()) {
                    return;
                }
            } finally {
                wakeLock.unlock();
            }
            if (!running.getAsBoolean()) {
                return;
            }
            try {
                seedAllQuietly(true);
                housekeeping.run();
            } catch (RuntimeException e) {
                log.warn("Feed partition keeper failed; will retry next interval", e);
            }
        }
    }

    /** Identifiers of the feed topic's tasks in any queue state: ready, scheduled, active or retrying. */
    private static Set<String> queuedIdentifiers(Varde engine, Feed<?> feed) {
        Set<String> identifiers = new HashSet<>();
        long after = 0;
        while (true) {
            List<VardeAdmin.QueuedTask> page = engine.admin().queuedTasks(feed.topicName(), null, after, QUEUED_PAGE);
            for (VardeAdmin.QueuedTask t : page) {
                identifiers.add(t.identifier());
            }
            if (page.size() < QUEUED_PAGE) {
                return identifiers;
            }
            after = page.getLast().taskId();
        }
    }
}
