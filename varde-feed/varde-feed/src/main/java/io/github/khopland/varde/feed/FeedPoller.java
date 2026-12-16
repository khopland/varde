package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.PartitionedSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Executes cursor-source and ack-source poll tasks for {@link VardeFeeds}. */
final class FeedPoller {

    private static final Logger log = LoggerFactory.getLogger(FeedPoller.class);

    private final BooleanSupplier started;
    private final Supplier<Varde> vardeSupplier;
    private final Supplier<DataSource> dataSourceSupplier;
    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;
    private final FeedReplayRunner replayRunner;

    FeedPoller(
        BooleanSupplier started,
        Supplier<Varde> vardeSupplier,
        Supplier<DataSource> dataSourceSupplier,
        Supplier<FeedStore> storeSupplier,
        Supplier<InstantSource> clockSupplier
    ) {
        this.started = started;
        this.vardeSupplier = vardeSupplier;
        this.dataSourceSupplier = dataSourceSupplier;
        this.storeSupplier = storeSupplier;
        this.clockSupplier = clockSupplier;
        this.replayRunner = new FeedReplayRunner(storeSupplier, clockSupplier);
    }

    <E> Decision handlePoll(Feed<E> feed, Task<String> task) throws Exception {
        if (!started.getAsBoolean()) {
            return Decision.later(feed.pollInterval());
        }
        String identifier = task.identifier();
        if (identifier.startsWith(VardeFeeds.REPLAY_LANE_PREFIX)) {
            return replayRunner.handleReplayPoll(feed, identifier.substring(VardeFeeds.REPLAY_LANE_PREFIX.length()), task);
        }
        if (task.failures() > 0) {
            notePreviousFailure(feed, identifier, task);
        }
        try {
            return feed.acknowledged() ? handleAckPoll(feed, identifier, task) : handleCursorPoll(feed, identifier, task);
        } catch (FeedChangedException e) {
            throw e; // a concurrent seek or poll, not a failure of the feed
        } catch (Exception e) {
            recordFailureQuietly(feed, identifier, FeedCursors.describe(e));
            throw e;
        }
    }

    /**
     * A retry whose previous attempt failed after the handler returned (a direct writer or the
     * commit itself) hasn't marked the partition failing yet: do it from the recorded attempt error.
     */
    private void notePreviousFailure(Feed<?> feed, String partition, Task<String> task) {
        try {
            FeedStore store = storeSupplier.get();
            Optional<FeedStore.PartitionRow> row = store.findPartition(feed.name(), partition);
            if (row.isEmpty() || row.get().failingSince() != null) {
                return;
            }
            vardeSupplier.get().admin().attemptErrors(task.id()).stream()
                .max(Comparator.comparingInt(VardeAdmin.AttemptError::attempt))
                .filter(err -> err.kind() != VardeAdmin.AttemptKind.UNCOUNTED_RETRY)
                .ifPresent(err -> store.recordFailure(feed.name(), partition,
                    FeedCursors.truncate(Objects.requireNonNullElse(err.error(), "Previous poll failed")),
                    clockSupplier.get().instant()));
        } catch (RuntimeException e) {
            log.debug("Failed to note the previous failure of {}/{}", feed.name(), partition, e);
        }
    }

    private void recordFailureQuietly(Feed<?> feed, String partition, String error) {
        try {
            storeSupplier.get().recordFailure(feed.name(), partition, error, clockSupplier.get().instant());
        } catch (RuntimeException e) {
            log.warn("Failed to mark {}/{} failing", feed.name(), partition, e);
        }
    }

    private <E, C> Decision handleCursorPoll(Feed<E> feed, String partition, Task<String> task) throws Exception {
        FeedStore store = storeSupplier.get();
        InstantSource clock = clockSupplier.get();
        CursorSource<E, C> source = feed.cursorSource();
        if (source instanceof PartitionedSource<?, ?, ?> ps && !ps.isPartitionActive(partition)) {
            return Decision.success();
        }
        Instant now = clock.instant();

        FeedStore.PartitionRow row = store.findPartition(feed.name(), partition).orElse(null);
        if (row == null || row.cursor() == null) {
            String initial = FeedCursors.encodeChecked(source.cursors(), source.beginning(partition));
            row = store.ensurePartition(feed.name(), partition, initial, now);
            if (row.cursor() == null) {
                store.seekPartition(feed.name(), partition, initial, "INIT", now);
                row = store.findPartition(feed.name(), partition)
                    .orElseThrow(() -> new VardeException("Partition disappeared: " + feed.name() + "/" + partition));
            }
        }
        if (row.paused()) {
            return Decision.success();
        }

        String currentText = Objects.requireNonNull(row.cursor(), "cursor");
        C cursor = source.cursors().decode(currentText);
        Page<E, C> page = source.read(partition, cursor, feed.pageSize());
        String nextText = FeedCursors.encodeChecked(source.cursors(), page.next());

        if (page.isEmpty() && nextText.equals(currentText)) {
            store.recordEmptyPoll(feed.name(), partition, row.version(), clock.instant());
            return pollAgainLater(feed, partition, task);
        }

        // Fast in-memory filtering before any TaskDraft creation or DB writes
        List<E> accepted = feed.applyFilter(page.entries());
        List<TaskDraft<?>> drafts = feed.routeEntries(partition, accepted);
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
            if (!store.advancePartition(conn, feed.name(), partition, expectedVersion, nextText, acceptedCount, 0, true, clock.instant())) {
                throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
            }
        });
        return Decision.success();
    }

    private <E, R> Decision handleAckPoll(Feed<E> feed, String lane, Task<String> task) throws Exception {
        FeedStore store = storeSupplier.get();
        Varde engine = vardeSupplier.get();
        DataSource ds = dataSourceSupplier.get();
        InstantSource clock = clockSupplier.get();
        AckSource<E, R> source = feed.ackSource();
        Instant now = clock.instant();

        FeedStore.PartitionRow row = store.ensurePartition(feed.name(), lane, null, now);
        if (row.paused()) {
            return Decision.success();
        }

        List<Delivery<E, R>> deliveries = source.receive(lane, feed.pageSize());
        if (deliveries.isEmpty()) {
            store.recordEmptyPoll(feed.name(), lane, row.version(), clock.instant());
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
                        routed = feed.routeEntries(lane, kept);
                    } catch (Exception e) {
                        failure = e;
                    }
                }
                if (failure != null) {
                    String detail = FeedCursors.describe(d, failure);
                    if (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                        log.error("Feed {}/{}: {}; rejecting it (DEAD_LETTER)", feed.name(), lane, detail, failure);
                        rejected.add(d.receipt());
                        continue;
                    }
                    if (store.takeSkipFailing(feed.name(), lane, detail, clock.instant())) {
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
                if (!store.advancePartition(conn, feed.name(), lane, row.version(), null, accepted.size(), rejected.size(), !halting,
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

    /** Marks the lane failing and retries the poll with the feed's backoff. */
    private Decision halt(Feed<?> feed, String lane, Exception cause, String detail) {
        log.error("Feed {}/{} halted: {}. The lane retries with backoff; deploy a fix, or call skipFailing(\"{}\") to reject it",
            feed.name(), lane, detail, feed.name(), cause);
        recordFailureQuietly(feed, lane, FeedCursors.truncate(detail));
        return Decision.retry(cause);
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

    private static <E, R> void nackQuietly(AckSource<E, R> source, String lane, List<R> receipts, Throwable primary) {
        try {
            source.nack(lane, receipts);
        } catch (Throwable suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}
