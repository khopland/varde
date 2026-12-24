package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Gives every partition and replay a task that reads it, looks for new ones now and then, and deletes what is old. */
final class FeedKeeper {

    private static final int QUEUED_PAGE = 500;
    private static final int KEY_BATCHES = 20;
    /** How long a start waits for the sources to answer. Those that take longer are read as soon as they do. */
    private static final Duration START_WAIT = Duration.ofSeconds(30);
    private static final Logger log = LoggerFactory.getLogger(FeedKeeper.class);

    private final Collection<Feed<?>> feeds;
    private final Duration interval;
    private final BooleanSupplier running;
    private final Varde engine;
    private final FeedStore store;
    private final FeedLogs logs;
    /** Where going through the deduplication keys of a feed stopped, unless it got through all of them. */
    private final Map<String, Stop> stops = new HashMap<>();
    private final CountDownLatch seeded = new CountDownLatch(1);
    private final Thread thread = Thread.ofVirtual().name("varde-feed-keeper").unstarted(this::run);

    FeedKeeper(Collection<Feed<?>> feeds, Duration interval, BooleanSupplier running, Varde engine, FeedStore store, FeedLogs logs) {
        this.feeds = feeds;
        this.interval = interval;
        this.running = running;
        this.engine = engine;
        this.store = store;
        this.logs = logs;
    }

    /** Returns once every partition that was found has a task, unless that takes too long. */
    void start() {
        thread.start();
        try {
            if (!seeded.await(START_WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                log.warn("The sources of some feeds have not answered in {}; starting without waiting for them", START_WAIT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    void stop() {
        thread.interrupt();
        try {
            thread.join(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        try {
            // Also the first time on this virtual thread, where a source that times out can interrupt any call it waits for
            attempt("start reading some partitions", () -> seedAll(false));
        } finally {
            seeded.countDown();
        }
        while (running.getAsBoolean()) {
            try {
                Thread.sleep(interval);
            } catch (InterruptedException e) {
                return; // stopped
            }
            attempt("start reading some partitions", () -> seedAll(true));
            attempt("delete old events of published feeds", logs::deleteOldEvents);
            attempt("delete old deduplication keys and replays", () -> {
                store.pruneReplays();
                feeds.forEach(this::pruneKeys);
            });
        }
    }

    private void attempt(String what, Runnable work) {
        try {
            work.run();
        } catch (Throwable t) { // a source may throw anything
            log.warn("Failed to {}; trying again in {}", what, interval, t);
        }
    }

    /** Seeds every feed, and then throws the first failure. */
    void seedAll(boolean onlyMissing) {
        eachThenThrow(feeds, feed -> seed(feed, feed.partitions(), onlyMissing));
    }

    private static <T> void eachThenThrow(Collection<T> items, Consumer<T> action) {
        RuntimeException failure = null;
        for (T item : items) {
            try {
                action.accept(item);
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
     * Creates the partitions that are new, and pushes a poll for each of {@code partitions} and for the feed's replays,
     * unless they are paused or completed.
     *
     * @param onlyMissing leave those alone that have a task, whether it waits for its time, runs or is being retried
     */
    void seed(Feed<?> feed, Collection<String> partitions, boolean onlyMissing) {
        Map<String, FeedRow> rows = rows(feed);
        List<FeedStore.Start> starts = new ArrayList<>();
        try {
            eachThenThrow(partitions, partition -> {
                FeedRow row = rows.get(partition);
                if (row == null || (row.cursor() == null && !feed.acknowledged())) {
                    starts.add(feed.start(partition));
                }
            });
        } finally {
            if (!starts.isEmpty()) {
                store.create(starts);
                rows.putAll(rows(feed));
            }
            Set<String> read = Set.copyOf(partitions);
            Set<String> due = rows.values().stream().filter(row -> !row.held() && (row.isReplay() || read.contains(row.partition())))
                .map(FeedRow::partition).collect(Collectors.toCollection(HashSet::new));
            if (onlyMissing && !due.isEmpty()) {
                due.removeAll(queued(feed));
            }
            if (!due.isEmpty()) {
                engine.pushAll(due.stream().map(partition -> feed.poll(partition, Duration.ZERO)).toList());
            }
        }
    }

    private Map<String, FeedRow> rows(Feed<?> feed) {
        return store.rows(List.of(feed.name())).stream().collect(Collectors.toMap(FeedRow::partition, Function.identity()));
    }

    /** The partitions that have a task in any state. */
    private Set<String> queued(Feed<?> feed) {
        Set<String> partitions = new HashSet<>();
        List<VardeAdmin.QueuedTask> page;
        long after = 0;
        do {
            page = engine.admin().topic(feed.topicName()).queuedTasks(null, after, QUEUED_PAGE);
            for (VardeAdmin.QueuedTask task : page) {
                partitions.add(task.identifier());
                after = task.taskId();
            }
        } while (page.size() == QUEUED_PAGE);
        return partitions;
    }

    /** Reads a partition, or all if null, now rather than after the poll interval or a retry's backoff. */
    void pollNow(Feed<?> feed, @Nullable String partition, Collection<String> partitions) {
        VardeEngine.unrecordedAdmin(engine).tasks(polls(feed, partition)).runNow();
        seed(feed, partitions, true);
    }

    /** The tasks that read a partition, or any of the feed's if null. */
    VardeAdmin.Selector polls(Feed<?> feed, @Nullable String partition) {
        VardeAdmin.Selector.Builder tasks = VardeAdmin.Selector.builder(feed.topicName()).limit(10_000);
        return (partition != null ? tasks.identifier(partition) : tasks).build();
    }

    /** Goes through some more of a feed's keys, from where the last time stopped, so that every partition gets its turn. */
    private void pruneKeys(Feed<?> feed) {
        if (!feed.deduplicates() || feed.options().dedupScope() != DedupScope.PERSISTENT) {
            return;
        }
        List<FeedRow> partitions = new ArrayList<>(store.rows(List.of(feed.name())));
        partitions.removeIf(row -> !row.isPartition());
        Stop stop = stops.getOrDefault(feed.name(), Stop.NOWHERE);
        int first = partitions.stream().map(FeedRow::id).toList().indexOf(stop.partition());
        String after = first < 0 ? "" : stop.key();
        Collections.rotate(partitions, -Math.max(0, first));
        int batches = 0;
        for (FeedRow partition : partitions) {
            while (after != null) {
                if (batches++ == KEY_BATCHES || !running.getAsBoolean()) {
                    stops.put(feed.name(), new Stop(partition.id(), after));
                    return;
                }
                after = store.pruneKeys(partition, after, feed.options().dedupRetention());
            }
            after = "";
        }
        stops.remove(feed.name());
    }

    /** The row id of a partition, and the last key of it that has been looked at. */
    private record Stop(long partition, String key) {
        static final Stop NOWHERE = new Stop(-1, "");
    }
}
