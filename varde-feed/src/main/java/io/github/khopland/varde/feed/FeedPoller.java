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
import java.util.function.Consumer;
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
        boolean backward = CursorAdvancePlan.readsBackward(feed.direction(), row.initialScanDone());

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

        CursorAdvancePlan plan = CursorAdvancePlan.of(feed.direction(), row.initialScanDone(), row.forwardCursor(),
            currentText, burstUpper, burstLowerText, burstFirstPage, nextText, page.more(), page.isEmpty(), stopped,
            runScopedDedup);
        if (plan.emptyPoll()) {
            if (runScopedDedup) {
                store.clearSeenKeys(feed.name(), partition, false);
            }
            store.recordEmptyPoll(feed.name(), partition, row.version(), clock.instant());
            observer.onPollCompleted(feed.name(), partition, false, FeedObserver.PollOutcome.EMPTY,
                0, 0, 0, 0, System.nanoTime() - startNanos);
            return pollAgainLater(feed, partition, task);
        }

        // Fast in-memory filtering before any deduplication, TaskDraft creation, or DB writes
        List<E> accepted = feed.applyFilter(rawEntries);
        long expectedVersion = row.version();
        boolean perEntryIsolation = !feed.isRelay()
            && !accepted.isEmpty()
            && (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER || row.skipFailing() > 0);
        Varde engine = vardeSupplier.get();
        PageTally tally = new PageTally();

        if (!perEntryIsolation) {
            feed.sendIfRelay(accepted);
            inTransaction(conn -> {
                Instant commitTime = clock.instant();
                List<E> unseen = runScopedDedup
                    ? deduplicateRun(store, conn, feed, partition, accepted, plan.persistRunKeys(), new LinkedHashSet<>())
                    : deduplicate(store, conn, feed, partition, accepted, commitTime);
                tally.ingested = unseen.size();
                process(feed, partition, conn, engine, unseen, tally);
                commitAdvance(store, conn, feed, partition, expectedVersion, plan, tally, commitTime);
            }, null);
            FeedObserver.PollOutcome outcome = rawEntries.isEmpty()
                ? FeedObserver.PollOutcome.EMPTY
                : FeedObserver.PollOutcome.PROCESSED;
            return finishCursorPoll(feed, partition, task, plan, outcome, rawEntries.size(), accepted.size(), tally,
                startNanos);
        }

        // Per-entry savepoint mode: isolates poison entries under DEAD_LETTER or operator skipFailing.
        Set<String> inMemoryRunSeen = new LinkedHashSet<>();
        inTransaction(conn -> {
            Instant commitTime = clock.instant();
            @Nullable E lastDoneEntry = null;
            for (E entry : accepted) {
                Set<String> entryRunKeys = new LinkedHashSet<>();
                try {
                    processUnderSavepoint(feed, partition, conn, engine, tally, () -> {
                        List<E> single = List.of(entry);
                        if (!runScopedDedup) {
                            return deduplicate(store, conn, feed, partition, single, commitTime);
                        }
                        return plan.persistRunKeys()
                            ? deduplicateRun(store, conn, feed, partition, single, true, inMemoryRunSeen)
                            : deduplicateInMemory(feed, single, inMemoryRunSeen, entryRunKeys);
                    });
                    inMemoryRunSeen.addAll(entryRunKeys);
                } catch (Exception e) {
                    String detail = FeedCursors.describe(e);
                    if (!rejectAllowed(store, conn, feed, partition, detail, e, "dead-lettering entry", "skipping entry")) {
                        tally.halt(e, detail);
                        break;
                    }
                    deadLetter(feed, partition, conn, engine, entry, e, tally);
                    tally.rejected++;
                }
                lastDoneEntry = entry;
            }

            if (tally.haltCause == null) {
                commitAdvance(store, conn, feed, partition, expectedVersion, plan, tally, commitTime);
            } else if ((tally.ingested > 0 || tally.rejected > 0)
                    && !backward
                    && source instanceof Bounded<?, ?> rawBounded
                    && lastDoneEntry != null) {
                // Keep what was done before the poison entry and halt on it.
                Bounded<E, C> bounded = (Bounded<E, C>) rawBounded;
                String partialCursor = FeedCursors.encodeChecked(
                    source.cursors(), bounded.after(partition, lastDoneEntry));
                if (!store.advancePartition(conn, feed.name(), partition, expectedVersion,
                        partialCursor, null, null,
                        tally.ingested, tally.rejected, false, false, false, commitTime)) {
                    throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
                }
                tally.commit(conn);
            } else {
                conn.rollback();
                throw tally.haltCause;
            }
        }, null);

        if (tally.haltCause != null) {
            scope.onError(tally.haltCause);
            return halt(feed, partition, tally.haltCause, Objects.requireNonNull(tally.haltDetail),
                rawEntries.size(), accepted.size(), tally.ingested, tally.rejected, startNanos);
        }
        return finishCursorPoll(feed, partition, task, plan, FeedObserver.PollOutcome.PROCESSED,
            rawEntries.size(), accepted.size(), tally, startNanos);
    }

    /** Advances the cursor as {@code plan} says, clears the run's dedup keys when it ended, and commits. */
    private static void commitAdvance(
        FeedStore store,
        Connection conn,
        Feed<?> feed,
        String partition,
        long expectedVersion,
        CursorAdvancePlan plan,
        PageTally tally,
        Instant commitTime
    ) throws SQLException {
        if (!store.advancePartition(conn, feed.name(), partition, expectedVersion,
                plan.nextCursor(), plan.lowerCursor(), plan.upperCursor(),
                tally.ingested, tally.rejected, true, plan.markCompleted(), plan.markInitialScanDone(), commitTime)) {
            throw new FeedChangedException("Partition changed concurrently: " + feed.name() + "/" + partition);
        }
        if (plan.clearRunKeysAfterCommit()) {
            store.clearSeenKeys(conn, feed.name(), partition, false);
        }
        tally.commit(conn);
    }

    private Decision finishCursorPoll(
        Feed<?> feed,
        String partition,
        Task<String> task,
        CursorAdvancePlan plan,
        FeedObserver.PollOutcome outcome,
        int rawCount,
        int acceptedCount,
        PageTally tally,
        long startNanos
    ) {
        if (!plan.markCompleted()) {
            scheduleNextPoll(feed, partition, task, plan.delayNextPoll());
        }
        observer.onPollCompleted(feed.name(), partition, false, outcome,
            rawCount, acceptedCount, tally.ingested, tally.rejected, System.nanoTime() - startNanos);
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
        int[] acceptedCount = {0};
        PageTally tally = new PageTally();

        // Run each delivery under a savepoint inside the commit transaction so poison deliveries
        // roll back their SQL writes, dedup keys, and drafts without losing earlier healthy deliveries.
        // Each has a pusher of its own, so nothing announces what one pushed before it was rolled back.
        inTransaction(conn -> {
            Instant commitTime = clock.instant();
            for (int i = 0; i < deliveries.size(); i++) {
                Delivery<E, R> d = deliveries.get(i);
                @Nullable Exception failure = d.failure();
                boolean decoded = failure == null;
                if (decoded) {
                    try {
                        processUnderSavepoint(feed, lane, conn, engine, tally, () -> {
                            List<E> kept = feed.applyFilter(List.of(d.entry()));
                            acceptedCount[0] += kept.size();
                            return deduplicate(store, conn, feed, lane, kept, commitTime);
                        });
                    } catch (Exception e) {
                        failure = e;
                    }
                }
                if (failure != null) {
                    String detail = FeedCursors.describe(d, failure);
                    if (!rejectAllowed(store, conn, feed, lane, detail, failure, "rejecting it", "rejecting it")) {
                        tally.halt(failure, detail);
                        for (int j = i; j < deliveries.size(); j++) {
                            released.add(deliveries.get(j).receipt());
                        }
                        break;
                    }
                    if (decoded) {
                        deadLetter(feed, lane, conn, engine, d.entry(), failure, tally);
                    }
                    rejected.add(d.receipt());
                    tally.rejected++;
                    continue;
                }
                receipts.add(d.receipt());
            }

            boolean halting = tally.haltCause != null;
            if (halting && receipts.isEmpty() && rejected.isEmpty()) {
                conn.rollback();
            } else {
                if (!store.advancePartition(conn, feed.name(), lane, row.version(), null, tally.ingested,
                        tally.rejected, !halting, commitTime)) {
                    throw new FeedChangedException("Ack lane changed concurrently: " + feed.name() + "/" + lane);
                }
                tally.commit(conn);
            }
        }, failure -> {
            List<R> all = new ArrayList<>(deliveries.size());
            for (Delivery<E, R> d : deliveries) {
                all.add(d.receipt());
            }
            nackQuietly(source, lane, all, failure);
        });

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
        if (tally.haltCause != null) {
            scope.onError(tally.haltCause);
            return halt(feed, lane, tally.haltCause, Objects.requireNonNull(tally.haltDetail),
                deliveries.size(), acceptedCount[0], tally.ingested, tally.rejected, startNanos);
        }

        scheduleNextPoll(feed, lane, task, deliveries.size() < feed.pageSize());
        observer.onPollCompleted(feed.name(), lane, false, FeedObserver.PollOutcome.PROCESSED,
            deliveries.size(), acceptedCount[0], tally.ingested, tally.rejected, System.nanoTime() - startNanos);
        return Decision.success();
    }

    /** What one poll's transaction did: its counts, the entry it halted on, and the pushers to announce. */
    private static final class PageTally {
        int ingested;
        int rejected;
        @Nullable Exception haltCause;
        @Nullable String haltDetail;
        final List<Varde.Pusher> pushers = new ArrayList<>();

        void halt(Exception cause, String detail) {
            haltCause = cause;
            haltDetail = detail;
        }

        /** Commits, then wakes workers for what was pushed. */
        void commit(Connection conn) throws SQLException {
            conn.commit();
            pushers.forEach(Varde.Pusher::afterCommit);
        }
    }

    @FunctionalInterface
    private interface TxWork {
        void run(Connection conn) throws Exception;
    }

    /**
     * Runs {@code work} in a transaction on a connection of its own; {@code work} commits. On a failure it rolls back
     * and calls {@code onFailure} before rethrowing.
     */
    private void inTransaction(TxWork work, @Nullable Consumer<Throwable> onFailure) throws Exception {
        try (Connection conn = dataSourceSupplier.get().getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                work.run(conn);
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (onFailure != null) {
                    onFailure.accept(t);
                }
                throw t;
            } finally {
                if (!conn.isClosed()) {
                    conn.setAutoCommit(prevAuto);
                }
            }
        }
    }

    /** Hands {@code unseen} to the feed's processor and pushes its drafts on a pusher of their own. */
    private static <E> void process(
        Feed<E> feed,
        String partition,
        Connection conn,
        Varde engine,
        List<E> unseen,
        PageTally tally
    ) throws Exception {
        if (unseen.isEmpty()) {
            return;
        }
        List<TaskDraft<?>> drafts = new ArrayList<>();
        feed.processPage(unseen, new FeedContext(partition, conn, drafts));
        Varde.Pusher pusher = engine.on(conn);
        for (TaskDraft<?> draft : drafts) {
            pusher.push(draft);
        }
        tally.pushers.add(pusher);
    }

    @FunctionalInterface
    private interface UnseenEntries<E> {
        List<E> select() throws Exception;
    }

    /**
     * Selects and processes one entry under a savepoint. A failure rolls back to the savepoint, so it undoes the
     * entry's writes, dedup keys and drafts but keeps earlier entries, and is rethrown.
     */
    private static <E> void processUnderSavepoint(
        Feed<E> feed,
        String partition,
        Connection conn,
        Varde engine,
        PageTally tally,
        UnseenEntries<E> unseen
    ) throws Exception {
        Savepoint sp = conn.setSavepoint();
        try {
            List<E> selected = unseen.select();
            process(feed, partition, conn, engine, selected, tally);
            conn.releaseSavepoint(sp);
            tally.ingested += selected.size();
        } catch (Exception e) {
            conn.rollback(sp);
            throw e;
        }
    }

    /**
     * Whether a failed entry may be rejected rather than halt its partition: always under
     * {@link PoisonPolicy#DEAD_LETTER}, else when the operator allowed it with {@code skipFailing}, which this uses up.
     */
    private boolean rejectAllowed(
        FeedStore store,
        Connection conn,
        Feed<?> feed,
        String partition,
        String detail,
        Exception failure,
        String deadLetterAction,
        String skipAction
    ) throws SQLException {
        if (feed.poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
            log.error("Feed {}/{}: {}; {} (DEAD_LETTER)", feed.name(), partition, detail, deadLetterAction, failure);
            return true;
        }
        if (store.takeSkipFailing(conn, feed.name(), partition, detail, clockSupplier.get().instant())) {
            log.warn("Feed {}/{}: {}; {} as allowed by skipFailing", feed.name(), partition, detail, skipAction,
                failure);
            return true;
        }
        return false;
    }

    /** Hands a rejected entry to the feed's dead-letter handler and pushes what it staged. */
    private static <E> void deadLetter(
        Feed<E> feed,
        String partition,
        Connection conn,
        Varde engine,
        E entry,
        Exception failure,
        PageTally tally
    ) throws Exception {
        List<TaskDraft<?>> drafts = new ArrayList<>();
        feed.handleDeadLetter(entry, failure, new FeedContext(partition, conn, drafts));
        if (!drafts.isEmpty()) {
            Varde.Pusher pusher = engine.on(conn);
            for (TaskDraft<?> draft : drafts) {
                pusher.push(draft);
            }
            tally.pushers.add(pusher);
        }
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
        scheduleNextPoll(feed, partition, task, true);
        return Decision.success();
    }

    /** Coalesces the partition's next poll, after the poll interval when {@code delay}, else at once. */
    private static void scheduleNextPoll(Feed<?> feed, String partition, Task<String> task, boolean delay) {
        TaskDraft.Builder<String> nextPoll = TaskDraft.builderInternal(feed.topicName(), STRING_TYPE, partition).coalesce();
        if (delay) {
            nextPoll.delay(feed.pollInterval());
        }
        task.push(nextPoll.build());
    }

    private static <E, R> void nackQuietly(AckSource<E, R> source, String lane, List<R> receipts, Throwable primary) {
        try {
            source.nack(lane, receipts);
        } catch (Throwable suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}
