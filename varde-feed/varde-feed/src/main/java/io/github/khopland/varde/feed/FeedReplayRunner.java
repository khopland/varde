package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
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

/** Executes bounded range-replay poll steps for {@link VardeFeeds}. */
final class FeedReplayRunner {

    private final Supplier<Varde> vardeSupplier;
    private final Supplier<DataSource> dataSourceSupplier;
    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;

    FeedReplayRunner(
        Supplier<Varde> vardeSupplier,
        Supplier<DataSource> dataSourceSupplier,
        Supplier<FeedStore> storeSupplier,
        Supplier<InstantSource> clockSupplier
    ) {
        this.vardeSupplier = vardeSupplier;
        this.dataSourceSupplier = dataSourceSupplier;
        this.storeSupplier = storeSupplier;
        this.clockSupplier = clockSupplier;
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
        CursorSource<E, C> source = feed.cursorSource();
        if (!(source instanceof Bounded<?, ?> rawBounded)) {
            throw new UnsupportedOperationException("Feed '" + feed.name() + "' does not implement Bounded");
        }
        Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;

        C current = source.cursors().decode(row.currentCursor());
        C to = source.cursors().decode(row.toCursor());
        if (bounded.compare(row.partition(), current, to) >= 0) {
            task.onCommit(conn -> store.advanceReplay(conn, replayId, row.version(), row.currentCursor(), 0, true, clock.instant()));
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

        final long expectedVersion = row.version();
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
                if (!store.advanceReplay(conn, replayId, expectedVersion, nextText, accepted.size(), finished, clock.instant())) {
                    throw new FeedChangedException("Replay changed concurrently: " + replayId);
                }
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
        return Decision.success();
    }

    private static <T> TaskDraft<T> tagReplayDraft(TaskDraft<T> draft, String replayId) {
        TaskDraft.Builder<T> b = draft.toBuilder().header(VardeFeeds.REPLAY_HEADER, replayId);
        if (draft.dedupKey() != null) {
            b.dedupKey(replayId + ":" + draft.dedupKey());
        }
        return b.build();
    }
}
