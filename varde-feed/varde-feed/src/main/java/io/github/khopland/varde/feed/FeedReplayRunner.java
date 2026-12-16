package io.github.khopland.varde.feed;

import java.sql.SQLException;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;

/** Executes bounded range-replay poll steps for {@link VardeFeeds}. */
final class FeedReplayRunner {

    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;

    FeedReplayRunner(Supplier<FeedStore> storeSupplier, Supplier<InstantSource> clockSupplier) {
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

        // Without hitting the end, every entry of the page is in bounds, so the replay moves to the
        // page's next cursor (which can move past skipped records, such as Kafka transaction
        // markers, even on an empty page), capped at the end of the range.
        C nextCursor = hitEnd || bounded.compare(row.partition(), page.next(), to) >= 0 ? to : page.next();
        boolean progressed = bounded.compare(row.partition(), nextCursor, current) > 0;

        // An empty read is not the end of the range: a source can return nothing for a while
        // (a slow first fetch, say). Finish early only when the source is caught up, so the range
        // reaches past what the source holds.
        boolean finished = bounded.compare(row.partition(), nextCursor, to) >= 0
            || (!progressed && FeedCursors.caughtUp(source, row.partition(), current, page));

        String nextText = FeedCursors.encodeChecked(source.cursors(), nextCursor);
        List<E> accepted = feed.applyFilter(inBounds);

        for (TaskDraft<?> draft : feed.routeEntries(row.partition(), accepted)) {
            task.push(tagReplayDraft(draft, replayId));
        }
        if (!finished) {
            TaskDraft.Builder<String> nextReplay = TaskDraft.builder(feed.topic(), VardeFeeds.REPLAY_LANE_PREFIX + replayId).coalesce();
            if (!progressed) {
                nextReplay.delay(feed.pollInterval());
            }
            task.push(nextReplay.build());
        }

        final long expectedVersion = row.version();
        final int acceptedCount = accepted.size();
        task.onCommit(conn -> {
            if (!accepted.isEmpty() && feed.hasWriters()) {
                try {
                    feed.writeDirect(accepted, conn);
                } catch (SQLException e) {
                    throw e;
                } catch (Exception e) {
                    throw new VardeException("Direct feed writer failed during replay " + replayId, e);
                }
            }
            if (!store.advanceReplay(conn, replayId, expectedVersion, nextText, acceptedCount, finished, clock.instant())) {
                throw new FeedChangedException("Replay changed concurrently: " + replayId);
            }
        });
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
