package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.PartitionedSource;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Executes cursor-source and ack-source poll tasks for {@link VardeFeeds}. */
final class FeedPoller {

    private static final Logger log = LoggerFactory.getLogger(FeedPoller.class);
    static final TypeRef<String> STRING_TYPE = TypeRef.of(String.class);
    static final String MDC_FEED = "varde.feed";
    static final String MDC_PARTITION = "varde.partition";
    static final String MDC_REPLAY = "varde.replay";

    private final BooleanSupplier started;
    private final Supplier<Varde> vardeSupplier;
    private final Supplier<DataSource> dataSourceSupplier;
    private final Supplier<FeedStore> storeSupplier;
    private final Supplier<InstantSource> clockSupplier;
    private final FeedObserver observer;
    private final FeedReplayRunner replayRunner;

    FeedPoller(
        BooleanSupplier started,
        Supplier<Varde> vardeSupplier,
        Supplier<DataSource> dataSourceSupplier,
        Supplier<FeedStore> storeSupplier,
        Supplier<InstantSource> clockSupplier,
        FeedObserver observer
    ) {
        this.started = started;
        this.vardeSupplier = vardeSupplier;
        this.dataSourceSupplier = dataSourceSupplier;
        this.storeSupplier = storeSupplier;
        this.clockSupplier = clockSupplier;
        this.observer = observer;
        this.replayRunner = new FeedReplayRunner(
            vardeSupplier, dataSourceSupplier, storeSupplier, clockSupplier, observer);
    }

    static void restoreMdc(String key, @Nullable String previous) {
        if (previous == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, previous);
        }
    }

    <E> Decision handlePoll(Feed<E> feed, Task<String> task) throws Exception {
        if (!started.getAsBoolean()) {
            return Decision.later(feed.pollInterval());
        }
        String identifier = task.identifier();
        if (identifier.startsWith(VardeFeeds.REPLAY_LANE_PREFIX)) {
            return replayRunner.handleReplayPoll(feed, identifier.substring(VardeFeeds.REPLAY_LANE_PREFIX.length()), task);
        }
        long startNanos = System.nanoTime();
        @Nullable String prevFeed = MDC.get(MDC_FEED);
        @Nullable String prevPartition = MDC.get(MDC_PARTITION);
        MDC.put(MDC_FEED, feed.name());
        MDC.put(MDC_PARTITION, identifier);
        FeedObserver.Scope scope = observer.openPollScope(feed.name(), identifier, false);
        try {
            if (task.failures() > 0) {
                notePreviousFailure(feed, identifier, task);
            }
            return feed.acknowledged()
                ? handleAckPoll(feed, identifier, task, startNanos, scope)
                : handleCursorPoll(feed, identifier, task, startNanos, scope);
        } catch (FeedChangedException e) {
            throw e; // a concurrent seek or poll, not a failure of the feed
        } catch (Exception e) {
            scope.onError(e);
            String detail = FeedCursors.describe(e);
            int failures = recordFailureQuietly(feed, identifier, detail);
            if (feed.shouldStopOnError(e, failures)) {
                autoStopPartitionQuietly(feed, identifier, detail);
                observer.onPollCompleted(feed.name(), identifier, false, FeedObserver.PollOutcome.STOPPED,
                    0, 0, 0, 0, System.nanoTime() - startNanos);
                return Decision.success();
            }
            observer.onPollCompleted(feed.name(), identifier, false, FeedObserver.PollOutcome.FAILED,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            throw e;
        } finally {
            scope.close();
            restoreMdc(MDC_FEED, prevFeed);
            restoreMdc(MDC_PARTITION, prevPartition);
        }
    }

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

    private int recordFailureQuietly(Feed<?> feed, String partition, String error) {
        try {
            return storeSupplier.get().recordFailure(feed.name(), partition, error, clockSupplier.get().instant());
        } catch (RuntimeException e) {
            log.warn("Failed to mark {}/{} failing", feed.name(), partition, e);
            return 1;
        }
    }

    private void autoStopPartitionQuietly(Feed<?> feed, String partition, String detail) {
        log.error("Feed {}/{} stopped automatically after error: {}", feed.name(), partition, detail);
        try {
            storeSupplier.get().setPaused(feed.name(), partition, true,
                FeedCursors.truncate("Stopped on error: " + detail), "varde-auto-stop", clockSupplier.get().instant());
        } catch (RuntimeException e) {
            log.warn("Failed to auto-pause {}/{}", feed.name(), partition, e);
        }
    }

    @SuppressWarnings("unchecked")
    private <E, C> Decision handleCursorPoll(
        Feed<E> feed,
        String partition,
        Task<String> task,
        long startNanos,
        FeedObserver.Scope scope
    ) throws Exception {
        FeedStore store = storeSupplier.get();
        InstantSource clock = clockSupplier.get();
        CursorSource<E, C> source = feed.cursorSource();
        if (source instanceof PartitionedSource<?, ?, ?> ps && !ps.isPartitionActive(partition)) {
            observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.SKIPPED,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return Decision.success();
        }
        Instant now = clock.instant();

        FeedStore.PartitionRow row = store.findPartition(feed.name(), partition).orElse(null);
        if (row == null || row.cursor() == null) {
            String initial = FeedCursors.encodeInitial(feed, partition);
            String forward = feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD ? initial : null;
            String upper = feed.direction() == FeedDirection.BACKWARD ? initial : null;
            row = store.ensurePartition(feed.name(), partition, initial, forward, null, upper, now);
            if (row.cursor() == null) {
                store.seekPartition(feed.name(), partition, initial, forward, null, upper, false, false, "INIT", now);
                row = store.findPartition(feed.name(), partition)
                    .orElseThrow(() -> new VardeException("Partition disappeared: " + feed.name() + "/" + partition));
            }
        }
        if (row.paused() || row.completed()) {
            observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.SKIPPED,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return Decision.success();
        }

        boolean runScopedDedup = feed.hasDeduplication() && feed.dedupScope() == DedupScope.RUN;
        String currentText = Objects.requireNonNull(row.cursor(), "cursor");
        boolean continuousBackward = feed.direction() == FeedDirection.BACKWARD;
        boolean backward = continuousBackward
            || feed.direction() == FeedDirection.BACKWARD_ONCE
            || (feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD && !row.initialScanDone());

        @Nullable String burstUpper = row.upperCursor();
        @Nullable String burstLowerText = row.lowerCursor();
        boolean burstFirstPage = false;
        Page<E, C> page;

        if (continuousBackward) {
            ReverseCursorSource<E, C> reverseSource = feed.reverseCursorSource();
            if (burstUpper == null) {
                // Idle between bursts: check if latest has moved past the lower high-water mark.
                C newLatest = reverseSource.latest(partition);
                String newLatestText = FeedCursors.encodeChecked(source.cursors(), newLatest);
                String effectiveLowerText = burstLowerText != null ? burstLowerText : currentText;
                C effectiveLower = source.cursors().decode(effectiveLowerText);
                boolean noNewEntries = newLatestText.equals(effectiveLowerText)
                    || (source instanceof Bounded<?, ?> rawBounded
                        && ((Bounded<E, C>) rawBounded).compare(partition, newLatest, effectiveLower) <= 0);
                if (noNewEntries) {
                    store.recordEmptyPoll(feed.name(), partition, row.version(), clock.instant());
                    observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.EMPTY,
                        0, 0, 0, 0, System.nanoTime() - startNanos);
                    return pollAgainLater(feed, partition, task);
                }
                burstUpper = newLatestText;
                burstLowerText = effectiveLowerText;
                burstFirstPage = true;
                page = reverseSource.readBackward(partition, newLatest, effectiveLower, feed.pageSize());
            } else {
                C cursor = source.cursors().decode(currentText);
                @Nullable C stopAfter = burstLowerText != null ? source.cursors().decode(burstLowerText) : null;
                page = reverseSource.readBackward(partition, cursor, stopAfter, feed.pageSize());
            }
        } else {
            C cursor = source.cursors().decode(currentText);
            page = backward
                ? feed.<C>reverseCursorSource().readBackward(partition, cursor, feed.pageSize())
                : source.read(partition, cursor, feed.pageSize());
        }
        String nextText = FeedCursors.encodeChecked(source.cursors(), page.next());

        List<E> rawEntries = page.entries();
        boolean stopped = false;
        if (feed.hasStopWhen() && !rawEntries.isEmpty()) {
            for (int i = 0; i < rawEntries.size(); i++) {
                if (feed.shouldStop(rawEntries.get(i))) {
                    rawEntries = rawEntries.subList(0, i);
                    stopped = true;
                    break;
                }
            }
        }

        String readStartText = burstFirstPage ? Objects.requireNonNull(burstUpper, "burstUpper") : currentText;
        boolean passEnded = stopped || !page.more() || (page.isEmpty() && nextText.equals(readStartText));
        boolean burstEnded = continuousBackward && passEnded;
        boolean transitionToForward = backward
            && feed.direction() == FeedDirection.BACKWARD_THEN_FORWARD
            && passEnded;
        boolean markInitialScanDone = transitionToForward || (burstEnded && !row.initialScanDone());
        boolean markCompleted = !transitionToForward && !continuousBackward && (
            stopped || (feed.direction().isOneShot() && passEnded)
        );

        String storedNextCursor;
        @Nullable String storedLowerCursor;
        @Nullable String storedUpperCursor;
        if (continuousBackward) {
            String upperHead = Objects.requireNonNull(burstUpper, "burstUpper");
            if (burstEnded) {
                storedNextCursor = upperHead;
                storedLowerCursor = upperHead;
                storedUpperCursor = null;
            } else {
                storedNextCursor = nextText;
                storedLowerCursor = burstLowerText;
                storedUpperCursor = upperHead;
            }
        } else if (transitionToForward) {
            storedNextCursor = Objects.requireNonNullElse(row.forwardCursor(), nextText);
            storedLowerCursor = null;
            storedUpperCursor = null;
        } else {
            storedNextCursor = nextText;
            storedLowerCursor = null;
            storedUpperCursor = null;
        }

        if (!markCompleted && !transitionToForward && !continuousBackward
                && page.isEmpty() && nextText.equals(currentText)) {
            if (runScopedDedup) {
                store.clearRunSeenKeys(feed.name(), partition);
            }
            store.recordEmptyPoll(feed.name(), partition, row.version(), clock.instant());
            observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.EMPTY,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return pollAgainLater(feed, partition, task);
        }

        // Single-page burst fast path: idle-started continuous BACKWARD burst that fits in one page
        // has no prior rows in varde.feed_run_seen_key and needs none after commit.
        boolean persistRunKeys = runScopedDedup && !(burstFirstPage && burstEnded);
        boolean clearRunKeysAfterCommit = persistRunKeys && (passEnded || markCompleted || transitionToForward);

        // Fast in-memory filtering before any deduplication, TaskDraft creation, or DB writes
        List<E> accepted = feed.applyFilter(rawEntries);
        final long expectedVersion = row.version();
        boolean perEntryIsolation = !feed.isRelay()
            && !accepted.isEmpty()
            && (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER || row.skipFailing() > 0);
        boolean delayNextPoll = burstEnded || (!continuousBackward && !page.more() && !transitionToForward);

        if (!perEntryIsolation) {
            feed.sendIfRelay(accepted);
            int ingestedCount;
            Varde engine = vardeSupplier.get();
            DataSource ds = dataSourceSupplier.get();
            try (Connection conn = ds.getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(false);
                Varde.Pusher pusher = engine.on(conn);
                try {
                    Instant commitTime = clock.instant();
                    List<E> unseen = runScopedDedup
                        ? deduplicateRun(store, conn, feed, partition, accepted, persistRunKeys, new LinkedHashSet<>())
                        : deduplicate(store, conn, feed, partition, accepted, commitTime);
                    ingestedCount = unseen.size();
                    if (!unseen.isEmpty()) {
                        List<TaskDraft<?>> drafts = new ArrayList<>();
                        FeedContext ctx = new FeedContext(partition, conn, drafts);
                        feed.processPage(unseen, ctx);
                        for (TaskDraft<?> draft : drafts) {
                            pusher.push(draft);
                        }
                    }
                    if (!store.advancePartition(conn, feed.name(), partition, expectedVersion,
                            storedNextCursor, storedLowerCursor, storedUpperCursor,
                            ingestedCount, 0, true, markCompleted, markInitialScanDone, commitTime)) {
                        throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
                    }
                    if (clearRunKeysAfterCommit) {
                        store.clearRunSeenKeys(conn, feed.name(), partition);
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

            if (!markCompleted) {
                TaskDraft.Builder<String> nextPoll = TaskDraft.builderInternal(feed.topicName(), STRING_TYPE, partition).coalesce();
                if (delayNextPoll) {
                    nextPoll.delay(feed.pollInterval());
                }
                task.push(nextPoll.build());
            }
            FeedObserver.PollOutcome outcome = rawEntries.isEmpty()
                ? FeedObserver.PollOutcome.EMPTY
                : FeedObserver.PollOutcome.PROCESSED;
            observer.onPollCompleted(feed.name(), partition, false, outcome,
                rawEntries.size(), accepted.size(), ingestedCount, 0, System.nanoTime() - startNanos);
            return Decision.success();
        }

        // Per-entry savepoint mode: isolates poison entries under DEAD_LETTER or operator skipFailing.
        Set<String> inMemoryRunSeen = new LinkedHashSet<>();
        int ingestedCount = 0;
        int rejectedCount = 0;
        @Nullable E lastDoneEntry = null;
        @Nullable Exception haltCause = null;
        @Nullable String haltDetail = null;

        Varde engine = vardeSupplier.get();
        DataSource ds = dataSourceSupplier.get();
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            List<Varde.Pusher> pushers = new ArrayList<>();
            try {
                Instant commitTime = clock.instant();
                for (E entry : accepted) {
                    Savepoint sp = conn.setSavepoint();
                    Set<String> entryRunKeys = new LinkedHashSet<>();
                    try {
                        List<E> single = List.of(entry);
                        List<E> unseen;
                        if (runScopedDedup) {
                            unseen = persistRunKeys
                                ? deduplicateRun(store, conn, feed, partition, single, true, inMemoryRunSeen)
                                : deduplicateInMemory(feed, single, inMemoryRunSeen, entryRunKeys);
                        } else {
                            unseen = deduplicate(store, conn, feed, partition, single, commitTime);
                        }
                        if (!unseen.isEmpty()) {
                            List<TaskDraft<?>> entryDrafts = new ArrayList<>();
                            FeedContext ctx = new FeedContext(partition, conn, entryDrafts);
                            feed.processPage(unseen, ctx);
                            Varde.Pusher pusher = engine.on(conn);
                            for (TaskDraft<?> draft : entryDrafts) {
                                pusher.push(draft);
                            }
                            conn.releaseSavepoint(sp);
                            pushers.add(pusher);
                            ingestedCount += unseen.size();
                        } else {
                            conn.releaseSavepoint(sp);
                        }
                        inMemoryRunSeen.addAll(entryRunKeys);
                        lastDoneEntry = entry;
                    } catch (Exception e) {
                        conn.rollback(sp);
                        String detail = FeedCursors.describe(e);
                        boolean allowed;
                        if (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                            log.error("Feed {}/{}: {}; dead-lettering entry (DEAD_LETTER)", feed.name(), partition, detail, e);
                            allowed = true;
                        } else if (store.takeSkipFailing(conn, feed.name(), partition, detail, clock.instant())) {
                            log.warn("Feed {}/{}: {}; skipping entry as allowed by skipFailing", feed.name(), partition, detail, e);
                            allowed = true;
                        } else {
                            allowed = false;
                        }
                        if (allowed) {
                            List<TaskDraft<?>> dlqDrafts = new ArrayList<>();
                            FeedContext dlqCtx = new FeedContext(partition, conn, dlqDrafts);
                            feed.handleDeadLetter(entry, e, dlqCtx);
                            if (!dlqDrafts.isEmpty()) {
                                Varde.Pusher dlqPusher = engine.on(conn);
                                for (TaskDraft<?> draft : dlqDrafts) {
                                    dlqPusher.push(draft);
                                }
                                pushers.add(dlqPusher);
                            }
                            rejectedCount++;
                            lastDoneEntry = entry;
                        } else {
                            haltCause = e;
                            haltDetail = detail;
                            break;
                        }
                    }
                }

                if (haltCause != null) {
                    if ((ingestedCount > 0 || rejectedCount > 0)
                            && !backward
                            && source instanceof Bounded<?, ?> rawBounded
                            && lastDoneEntry != null) {
                        Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;
                        String partialCursor = FeedCursors.encodeChecked(
                            source.cursors(), bounded.after(partition, lastDoneEntry));
                        if (!store.advancePartition(conn, feed.name(), partition, expectedVersion,
                                partialCursor, null, null,
                                ingestedCount, rejectedCount, false, false, false, commitTime)) {
                            throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
                        }
                        conn.commit();
                        pushers.forEach(Varde.Pusher::afterCommit);
                    } else {
                        conn.rollback();
                        throw haltCause;
                    }
                } else {
                    if (!store.advancePartition(conn, feed.name(), partition, expectedVersion,
                            storedNextCursor, storedLowerCursor, storedUpperCursor,
                            ingestedCount, rejectedCount, true, markCompleted, markInitialScanDone, commitTime)) {
                        throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
                    }
                    if (clearRunKeysAfterCommit) {
                        store.clearRunSeenKeys(conn, feed.name(), partition);
                    }
                    conn.commit();
                    pushers.forEach(Varde.Pusher::afterCommit);
                }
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

        if (haltCause != null) {
            scope.onError(haltCause);
            return halt(feed, partition, haltCause, Objects.requireNonNull(haltDetail),
                rawEntries.size(), accepted.size(), ingestedCount, rejectedCount, startNanos);
        }

        if (!markCompleted) {
            TaskDraft.Builder<String> nextPoll = TaskDraft.builderInternal(feed.topicName(), STRING_TYPE, partition).coalesce();
            if (delayNextPoll) {
                nextPoll.delay(feed.pollInterval());
            }
            task.push(nextPoll.build());
        }
        observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.PROCESSED,
            rawEntries.size(), accepted.size(), ingestedCount, rejectedCount, System.nanoTime() - startNanos);
        return Decision.success();
    }

    static <E> List<E> deduplicateRun(
        FeedStore store,
        Connection conn,
        Feed<E> feed,
        String partition,
        List<E> accepted,
        boolean persistToDb,
        Set<String> inMemorySeen
    ) throws SQLException {
        if (!feed.hasDeduplication() || accepted.isEmpty()) {
            return accepted;
        }
        if (!persistToDb) {
            return deduplicateInMemory(feed, accepted, Set.of(), inMemorySeen);
        }
        Set<String> seenInPage = new LinkedHashSet<>();
        List<E> pageUnique = new ArrayList<>(accepted.size());
        List<@Nullable String> entryKeys = new ArrayList<>(accepted.size());
        List<String> keysToClaim = new ArrayList<>(accepted.size());
        for (E entry : accepted) {
            @Nullable String key = feed.dedupKey(entry);
            if (key != null) {
                if (!seenInPage.add(key)) {
                    continue;
                }
                keysToClaim.add(key);
            }
            pageUnique.add(entry);
            entryKeys.add(key);
        }
        if (keysToClaim.isEmpty()) {
            return pageUnique;
        }
        Set<String> claimed = store.claimRunUnseenKeys(conn, feed.name(), partition, keysToClaim);
        List<E> unseen = new ArrayList<>(pageUnique.size());
        for (int i = 0; i < pageUnique.size(); i++) {
            @Nullable String key = entryKeys.get(i);
            if (key == null || claimed.contains(key)) {
                unseen.add(pageUnique.get(i));
            }
        }
        return unseen;
    }

    static <E> List<E> deduplicateInMemory(
        Feed<E> feed,
        List<E> accepted,
        Set<String> priorKeys,
        Set<String> newKeysOut
    ) {
        if (!feed.hasDeduplication() || accepted.isEmpty()) {
            return accepted;
        }
        List<E> unseen = new ArrayList<>(accepted.size());
        for (E entry : accepted) {
            @Nullable String key = feed.dedupKey(entry);
            if (key == null) {
                unseen.add(entry);
            } else if (!priorKeys.contains(key) && newKeysOut.add(key)) {
                unseen.add(entry);
            }
        }
        return unseen;
    }

    static <E> List<E> deduplicate(
        FeedStore store,
        Connection conn,
        Feed<E> feed,
        String partition,
        List<E> accepted,
        Instant now
    ) throws SQLException {
        if (!feed.hasDeduplication() || accepted.isEmpty()) {
            return accepted;
        }
        Set<String> seenInPage = new LinkedHashSet<>();
        List<E> pageUnique = new ArrayList<>(accepted.size());
        List<@Nullable String> entryKeys = new ArrayList<>(accepted.size());
        List<String> keysToClaim = new ArrayList<>(accepted.size());
        for (E entry : accepted) {
            @Nullable String key = feed.dedupKey(entry);
            if (key != null) {
                if (!seenInPage.add(key)) {
                    continue;
                }
                keysToClaim.add(key);
            }
            pageUnique.add(entry);
            entryKeys.add(key);
        }
        if (keysToClaim.isEmpty()) {
            return pageUnique;
        }
        Set<String> claimed = store.claimUnseenKeys(
            conn, feed.name(), partition, keysToClaim, now.minus(feed.dedupRefresh()), now);
        List<E> unseen = new ArrayList<>(pageUnique.size());
        for (int i = 0; i < pageUnique.size(); i++) {
            @Nullable String key = entryKeys.get(i);
            if (key == null || claimed.contains(key)) {
                unseen.add(pageUnique.get(i));
            }
        }
        return unseen;
    }

    private <E, R> Decision handleAckPoll(
        Feed<E> feed,
        String lane,
        Task<String> task,
        long startNanos,
        FeedObserver.Scope scope
    ) throws Exception {
        FeedStore store = storeSupplier.get();
        Varde engine = vardeSupplier.get();
        DataSource ds = dataSourceSupplier.get();
        InstantSource clock = clockSupplier.get();
        AckSource<E, R> source = feed.ackSource();
        Instant now = clock.instant();

        FeedStore.PartitionRow row = store.ensurePartition(feed.name(), lane, null, now);
        if (row.paused() || row.completed()) {
            observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.SKIPPED,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return Decision.success();
        }

        List<Delivery<E, R>> deliveries = source.receive(lane, feed.pageSize());
        if (deliveries.isEmpty()) {
            store.recordEmptyPoll(feed.name(), lane, row.version(), clock.instant());
            observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.EMPTY,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return pollAgainLater(feed, lane, task);
        }

        List<R> receipts = new ArrayList<>(deliveries.size());
        List<R> rejected = new ArrayList<>();
        List<R> released = new ArrayList<>();
        @Nullable Exception haltCause = null;
        @Nullable String haltDetail = null;
        int acceptedCount = 0;
        int ingestedCount = 0;

        // Run each delivery under a savepoint inside the commit transaction so poison deliveries
        // roll back their SQL writes, dedup keys, and drafts without losing earlier healthy deliveries.
        // Each has a pusher of its own, so nothing announces what one pushed before it was rolled back.
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            List<Varde.Pusher> pushers = new ArrayList<>();
            try {
                Instant commitTime = clock.instant();
                for (int i = 0; i < deliveries.size(); i++) {
                    Delivery<E, R> d = deliveries.get(i);
                    @Nullable Exception failure = d.failure();
                    boolean decoded = failure == null;
                    if (decoded) {
                        Savepoint sp = conn.setSavepoint();
                        try {
                            List<E> kept = feed.applyFilter(List.of(d.entry()));
                            acceptedCount += kept.size();
                            List<E> unseen = deduplicate(store, conn, feed, lane, kept, commitTime);
                            if (!unseen.isEmpty()) {
                                List<TaskDraft<?>> deliveryDrafts = new ArrayList<>();
                                FeedContext ctx = new FeedContext(lane, conn, deliveryDrafts);
                                feed.processPage(unseen, ctx);
                                Varde.Pusher pusher = engine.on(conn);
                                for (TaskDraft<?> draft : deliveryDrafts) {
                                    pusher.push(draft);
                                }
                                conn.releaseSavepoint(sp);
                                pushers.add(pusher);
                                ingestedCount += unseen.size();
                            } else {
                                conn.releaseSavepoint(sp);
                            }
                        } catch (Exception e) {
                            conn.rollback(sp);
                            failure = e;
                        }
                    }
                    if (failure != null) {
                        String detail = FeedCursors.describe(d, failure);
                        boolean allowed;
                        if (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                            log.error("Feed {}/{}: {}; rejecting it (DEAD_LETTER)", feed.name(), lane, detail, failure);
                            allowed = true;
                        } else if (store.takeSkipFailing(conn, feed.name(), lane, detail, clock.instant())) {
                            log.warn("Feed {}/{}: {}; rejecting it as allowed by skipFailing", feed.name(), lane, detail, failure);
                            allowed = true;
                        } else {
                            allowed = false;
                        }
                        if (allowed) {
                            if (decoded) {
                                List<TaskDraft<?>> dlqDrafts = new ArrayList<>();
                                FeedContext dlqCtx = new FeedContext(lane, conn, dlqDrafts);
                                feed.handleDeadLetter(d.entry(), failure, dlqCtx);
                                if (!dlqDrafts.isEmpty()) {
                                    Varde.Pusher dlqPusher = engine.on(conn);
                                    for (TaskDraft<?> draft : dlqDrafts) {
                                        dlqPusher.push(draft);
                                    }
                                    pushers.add(dlqPusher);
                                }
                            }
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
                }

                boolean halting = haltCause != null;
                if (halting && receipts.isEmpty() && rejected.isEmpty()) {
                    conn.rollback();
                } else {
                    if (!store.advancePartition(conn, feed.name(), lane, row.version(), null, ingestedCount,
                            rejected.size(), !halting, commitTime)) {
                        throw new FeedChangedException("Ack lane changed concurrently: " + feed.name() + "/" + lane);
                    }
                    conn.commit();
                    pushers.forEach(Varde.Pusher::afterCommit);
                }
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                List<R> all = new ArrayList<>(deliveries.size());
                for (Delivery<E, R> d : deliveries) {
                    all.add(d.receipt());
                }
                nackQuietly(source, lane, all, t);
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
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
        try {
            if (!receipts.isEmpty()) {
                source.ack(lane, receipts);
            }
        } catch (Exception e) {
            log.warn("Failed to ack {} deliveries on feed {}/{} after commit; broker may redeliver",
                receipts.size(), feed.name(), lane, e);
        }
        if (haltCause != null) {
            scope.onError(haltCause);
            return halt(feed, lane, haltCause, Objects.requireNonNull(haltDetail),
                deliveries.size(), acceptedCount, ingestedCount, rejected.size(), startNanos);
        }

        TaskDraft.Builder<String> nextPoll = TaskDraft.builderInternal(feed.topicName(), STRING_TYPE, lane).coalesce();
        if (deliveries.size() < feed.pageSize()) {
            nextPoll.delay(feed.pollInterval());
        }
        task.push(nextPoll.build());
        observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.PROCESSED,
            deliveries.size(), acceptedCount, ingestedCount, rejected.size(), System.nanoTime() - startNanos);
        return Decision.success();
    }

    private Decision halt(
        Feed<?> feed,
        String lane,
        Exception cause,
        String detail,
        int rawCount,
        int acceptedCount,
        int ingestedCount,
        int rejectedCount,
        long startNanos
    ) {
        log.error("Feed {}/{} halted: {}. The lane retries with backoff; deploy a fix, or call skipFailing(\"{}\") to reject it",
            feed.name(), lane, detail, feed.name(), cause);
        int failures = recordFailureQuietly(feed, lane, FeedCursors.truncate(detail));
        if (feed.shouldStopOnError(cause, failures)) {
            autoStopPartitionQuietly(feed, lane, detail);
            observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.STOPPED,
                rawCount, acceptedCount, ingestedCount, rejectedCount, System.nanoTime() - startNanos);
            return Decision.success();
        }
        observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.FAILED,
            rawCount, acceptedCount, ingestedCount, rejectedCount, System.nanoTime() - startNanos);
        return Decision.retry(cause);
    }

    private static Decision pollAgainLater(Feed<?> feed, String partition, Task<String> task) {
        task.push(TaskDraft.builderInternal(feed.topicName(), STRING_TYPE, partition).coalesce().delay(feed.pollInterval()).build());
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
