package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

/** Executes bounded range-replay poll steps for {@link VardeFeeds}. */
final class FeedReplayRunner {

    private final Supplier<Varde> vardeSupplier;
    private final Supplier<DataSource> dataSourceSupplier;
    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;
    private final FeedObserver observer;

    FeedReplayRunner(
        Supplier<Varde> vardeSupplier,
        Supplier<DataSource> dataSourceSupplier,
        Supplier<FeedStore> storeSupplier,
        Supplier<InstantSource> clockSupplier,
        FeedObserver observer
    ) {
        this.vardeSupplier = vardeSupplier;
        this.dataSourceSupplier = dataSourceSupplier;
        this.storeSupplier = storeSupplier;
        this.clockSupplier = clockSupplier;
        this.observer = observer;
    }

    @SuppressWarnings("unchecked")
    <E, C> Decision handleReplayPoll(Feed<E> feed, String replayId, Task<String> task) throws Exception {
        FeedStore store = storeSupplier.get();
        InstantSource clock = clockSupplier.get();
        Optional<FeedStore.ReplayRow> opt = store.findReplay(replayId);
        if (opt.isEmpty() || opt.get().state() != ReplayStatus.State.RUNNING) {
            return Decision.success();
        }
        FeedStore.ReplayRow row = opt.get();
        long startNanos = System.nanoTime();
        @Nullable String prevFeed = MDC.get(FeedPoller.MDC_FEED);
        @Nullable String prevPartition = MDC.get(FeedPoller.MDC_PARTITION);
        @Nullable String prevReplay = MDC.get(FeedPoller.MDC_REPLAY);
        MDC.put(FeedPoller.MDC_FEED, feed.name());
        MDC.put(FeedPoller.MDC_PARTITION, row.partition());
        MDC.put(FeedPoller.MDC_REPLAY, replayId);
        FeedObserver.Scope scope = observer.openPollScope(feed.name(), row.partition(), true);
        try {
            if (store.isPaused(feed.name(), row.partition())) {
                observer.onPollCompleted(feed.name(), row.partition(), true, FeedObserver.PollOutcome.SKIPPED,
                    0, 0, 0, 0, System.nanoTime() - startNanos);
                return Decision.later(feed.pollInterval());
            }
            CursorSource<E, C> source = feed.cursorSource();
            if (!(source instanceof Bounded<?, ?> rawBounded)) {
                throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not implement Bounded");
            }
            Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;

            C current = source.cursors().decode(row.currentCursor());
            C to = source.cursors().decode(row.toCursor());
            if (bounded.compare(row.partition(), current, to) >= 0) {
                task.onCommit(conn -> advance(store, conn, row, row.currentCursor(), 0, true, clock.instant()));
                observer.onPollCompleted(feed.name(), row.partition(), true, FeedObserver.PollOutcome.EMPTY,
                    0, 0, 0, 0, System.nanoTime() - startNanos);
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

            C nextCursor = hitEnd || bounded.compare(row.partition(), page.next(), to) >= 0 ? to : page.next();
            boolean progressed = bounded.compare(row.partition(), nextCursor, current) > 0;

            boolean finished = bounded.compare(row.partition(), nextCursor, to) >= 0
                || (!progressed && FeedCursors.caughtUp(source, row.partition(), current, page));

            String nextText = FeedCursors.encodeChecked(source.cursors(), nextCursor);
            List<E> accepted = feed.applyFilter(inBounds);

            feed.sendIfRelay(accepted);
            Varde engine = vardeSupplier.get();
            DataSource ds = dataSourceSupplier.get();
            try (Connection conn = ds.getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                Varde.Pusher pusher = engine.on(conn);
                try {
                    if (!accepted.isEmpty()) {
                        List<TaskDraft<?>> drafts = new ArrayList<>();
                        FeedContext ctx = new FeedContext(row.partition(), conn, drafts);
                        feed.processPage(accepted, ctx);
                        for (TaskDraft<?> draft : drafts) {
                            pusher.push(tagReplayDraft(draft, replayId));
                        }
                    }
                    advance(store, conn, row, nextText, accepted.size(), finished, clock.instant());
                    conn.commit();
                    pusher.afterCommit();
                } catch (Throwable t) {
                    try {
                        conn.rollback();
                    } catch (SQLException suppressed) {
                        t.addSuppressed(suppressed);
                    }
                    throw t;
                } finally {
                    if (!conn.isClosed()) {
                        conn.setAutoCommit(prevAuto);
                    }
                }
            }

            if (!finished) {
                TaskDraft.Builder<String> nextReplay = TaskDraft.builderInternal(
                    feed.topicName(), FeedPoller.STRING_TYPE, VardeFeeds.REPLAY_LANE_PREFIX + replayId).coalesce();
                if (!progressed) {
                    nextReplay.delay(feed.pollInterval());
                }
                task.push(nextReplay.build());
            }
            FeedObserver.PollOutcome outcome = inBounds.isEmpty()
                ? FeedObserver.PollOutcome.EMPTY
                : FeedObserver.PollOutcome.PROCESSED;
            observer.onPollCompleted(feed.name(), row.partition(), true, outcome,
                inBounds.size(), accepted.size(), accepted.size(), 0, System.nanoTime() - startNanos);
            return Decision.success();
        } catch (Throwable t) {
            scope.onError(t);
            if (!(t instanceof FeedChangedException)) {
                observer.onPollCompleted(feed.name(), row.partition(), true, FeedObserver.PollOutcome.FAILED,
                    0, 0, 0, 0, System.nanoTime() - startNanos);
            }
            throw t;
        } finally {
            scope.close();
            FeedPoller.restoreMdc(FeedPoller.MDC_FEED, prevFeed);
            FeedPoller.restoreMdc(FeedPoller.MDC_PARTITION, prevPartition);
            FeedPoller.restoreMdc(FeedPoller.MDC_REPLAY, prevReplay);
        }
    }

    /** Fails if the replay moved, was cancelled or was paused since {@code row} was read: the next poll sees which. */
    private static void advance(
        FeedStore store, Connection conn, FeedStore.ReplayRow row, String cursor, int items, boolean finished, Instant now
    ) throws SQLException {
        if (!store.advanceReplay(conn, row.id(), row.version(), cursor, items, finished, now)) {
            throw new FeedChangedException("Replay changed concurrently: " + row.id());
        }
    }

    private static <T> TaskDraft<T> tagReplayDraft(TaskDraft<T> draft, String replayId) {
        TaskDraft.Builder<T> b = draft.toBuilder().header(VardeFeeds.REPLAY_HEADER, replayId);
        if (draft.dedupKey() != null) {
            b.dedupKey(replayId + ":" + draft.dedupKey());
        }
        return b.build();
    }
}
