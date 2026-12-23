package io.github.khopland.varde.feed;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.engine.EngineSupport;
import io.github.khopland.varde.feed.FeedObserver.PollOutcome;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;
import io.github.khopland.varde.feed.source.PartitionedSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Reads partitions and replays, a page at a time: a task for each reads until there is nothing left. */
final class FeedPoller {

    /** How long a task goes on reading before it gives other partitions a turn. */
    private static final long TURN_NANOS = Duration.ofSeconds(1).toNanos();
    private static final int MAX_ERROR_LENGTH = 2_000;
    private static final Logger log = LoggerFactory.getLogger(FeedPoller.class);

    private final BooleanSupplier running;
    /** Whether this node interrupts its handlers to stop: what fails then says nothing about the feed or its entries. */
    private final BooleanSupplier interrupted;
    private final Varde engine;
    private final DataSource dataSource;
    private final FeedStore store;
    private final FeedObserver observer;

    FeedPoller(
        BooleanSupplier running, BooleanSupplier interrupted, Varde engine, DataSource dataSource, FeedStore store, FeedObserver observer
    ) {
        this.running = running;
        this.interrupted = interrupted;
        this.engine = engine;
        this.dataSource = dataSource;
        this.store = store;
        this.observer = observer;
    }

    <E> Decision handle(Feed<E> feed, Task<String> task) throws Exception {
        FeedRow row = load(feed, task.identifier());
        if (row == null) {
            return Decision.success();
        }
        long start = System.nanoTime();
        if (row.held()) {
            observe(row, PollOutcome.SKIPPED, 0, 0, 0, 0, start);
            return Decision.success();
        }
        Page<E, ?> page;
        try (var _ = MDC.putCloseable("varde.feed", feed.name());
             var _ = MDC.putCloseable("varde.partition", row.reads());
             var _ = row.isReplay() ? MDC.putCloseable("varde.replay", row.replayId()) : null) {
            do {
                page = new Page<>(feed, row);
                page.run();
                row = page.row;
            } while (page.more && !row.held() && running.getAsBoolean() && !task.isCancelRequested()
                && System.nanoTime() - start < TURN_NANOS);
        }
        if (!row.held()) {
            task.push(feed.poll(task.identifier(), page.more ? Duration.ZERO : feed.options().pollInterval()));
        }
        return Decision.success();
    }

    /** The partition, created if it is new, or null for one that is gone. */
    private @Nullable FeedRow load(Feed<?> feed, String partition) {
        boolean replay = partition.startsWith(VardeFeeds.REPLAY_LANE_PREFIX);
        if (!replay && feed.source() instanceof PartitionedSource<?, ?> dynamic && !dynamic.isActive(partition)) {
            return null;
        }
        FeedRow row = store.row(feed.name(), partition);
        if (!replay && (row == null || (row.cursor() == null && !feed.acknowledged()))) {
            store.create(List.of(feed.start(partition)));
            row = store.row(feed.name(), partition);
        }
        return row;
    }

    private void observe(FeedRow row, PollOutcome outcome, int raw, int accepted, int ingested, int rejected, long start) {
        observer.onPollCompleted(new FeedObserver.Poll(row.feed(), row.reads(), row.isReplay(), outcome, raw, accepted,
            ingested, rejected, System.nanoTime() - start));
    }

    /** Runs entries that no source gave through the feed, without moving it. */
    <E> int inject(Feed<E> feed, String partition, List<E> entries) throws Exception {
        FeedRow row = load(feed, partition);
        if (row == null) {
            throw new IllegalStateException("Partition '" + partition + "' is not active");
        }
        Page<E, ?> page = new Page<>(feed, row);
        try (FeedTx tx = new FeedTx(dataSource, engine, null, true);
             var _ = MDC.putCloseable("varde.feed", feed.name());
             var _ = MDC.putCloseable("varde.partition", partition)) {
            page.handle(tx, entries, feed.options().dedupScope() == DedupScope.PERSISTENT);
            if (page.ingested > 0) {
                store.injected(tx.connection(), row, page.ingested);
                tx.commit();
            }
        }
        return page.ingested;
    }

    /** One page of a partition or replay. */
    private final class Page<E, R> {

        private final Feed<E> feed;
        private FeedRow row;
        private boolean more;
        private int raw;
        private int accepted;
        private int ingested;
        private boolean filtered;
        /** What a queue delivered, and what became of it. */
        private List<Delivery<E, R>> deliveries = List.of();
        private final List<R> done = new ArrayList<>();
        private final List<R> rejected = new ArrayList<>();
        /** The failures of entries that were rejected because an operator allowed it. */
        private final List<String> skipped = new ArrayList<>();
        private @Nullable E last;
        private @Nullable Exception halt;
        private @Nullable String detail;

        Page(Feed<E> feed, FeedRow row) {
            this.feed = feed;
            this.row = row;
        }

        void run() throws Exception {
            long start = System.nanoTime();
            FeedRow before = row;
            try (FeedObserver.Scope scope = observer.openPollScope(feed.name(), row.reads(), row.isReplay())) {
                PollOutcome outcome;
                try {
                    outcome = feed.acknowledged() ? receive() : read();
                } catch (FeedChangedException e) {
                    throw e; // a seek or another poll at the same time, not a failure of the feed
                } catch (Throwable t) {
                    Exception e = EngineSupport.asException(t);
                    scope.onError(t);
                    boolean kept = row.version() != before.version();
                    boolean stop = !interrupted.getAsBoolean() && failed(e);
                    observe(before, stop ? PollOutcome.STOPPED : PollOutcome.FAILED, raw, accepted, kept ? ingested : 0,
                        kept ? rejected.size() : 0, start);
                    if (!stop) {
                        throw t;
                    }
                    row = Objects.requireNonNullElse(store.row(feed.name(), row.partition()), row);
                    return;
                }
                observe(before, outcome, raw, accepted, ingested, rejected.size(), start);
            }
        }

        /** Records a failure, and returns whether it paused the partition. */
        private boolean failed(Exception e) {
            String error = truncate(detail != null ? detail : e.toString());
            String name = feed.name() + "/" + row.partition();
            int failures = 1;
            try {
                failures = store.fail(row, error);
            } catch (RuntimeException f) {
                log.warn("Failed to mark {} failing", name, f);
            }
            if (row.isReplay() || !feed.shouldStopOnError(e, failures)) {
                return false;
            }
            log.error("Feed {} stopped automatically after error: {}", name, error);
            store.pause(feed.name(), row.partition(), true, truncate("Stopped on error: " + error), "varde-auto-stop");
            return true;
        }

        private PollOutcome read() throws Exception {
            FeedStep<E> step = FeedStep.read(feed, row);
            raw = step.entries().size();
            if (step.idle()) {
                return idle();
            }
            process(step);
            more = step.more();
            if (halt != null) {
                throw halt;
            }
            return raw == 0 ? PollOutcome.EMPTY : PollOutcome.PROCESSED;
        }

        private PollOutcome receive() throws Exception {
            AckSource<E, R> source = feed.source(AckSource.class);
            String lane = row.partition();
            deliveries = source.receive(lane, feed.options().pageSize());
            raw = deliveries.size();
            if (raw == 0) {
                return idle();
            }
            more = raw >= feed.options().pageSize();
            try {
                process(FeedStep.delivered(deliveries.stream().filter(Delivery::decoded).map(Delivery::entry).toList(), more));
            } catch (Throwable t) {
                try {
                    source.nack(lane, deliveries.stream().map(Delivery::receipt).toList());
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            }
            settle("release", deliveries.subList(done.size() + rejected.size(), raw).stream().map(Delivery::receipt).toList(), source::nack);
            settle("reject", rejected, source::reject);
            settle("ack", done, source::ack);
            if (halt != null) {
                throw halt;
            }
            return PollOutcome.PROCESSED;
        }

        private void settle(String how, List<R> receipts, Settle<R> call) {
            try {
                if (!receipts.isEmpty()) {
                    call.accept(row.partition(), receipts);
                }
            } catch (Throwable t) {
                EngineSupport.rethrowFatal(t);
                log.warn("Failed to {} {} deliveries on feed {}/{}; the broker may redeliver them", how, receipts.size(),
                    feed.name(), row.partition(), t);
            }
        }

        private PollOutcome idle() {
            if (row.stale()) {
                store.idle(row);
            }
            if (feed.deduplicates() && feed.dedupRefresh() == null) {
                store.endRun(row); // nothing left to read ends a run
            }
            return PollOutcome.EMPTY;
        }

        /** Handles the page and moves on. Entries that fail are rejected, if that is allowed, or {@link #halt} it. */
        private void process(FeedStep<E> step) throws Exception {
            boolean isolates = !feed.isRelay()
                && (feed.acknowledged() || feed.options().poisonPolicy() == PoisonPolicy.DEAD_LETTER || row.skips() > 0);
            if (step.entries().size() == raw) {
                try (FeedTx tx = new FeedTx(dataSource, engine, row.replayId(), feed.acknowledged())) {
                    handle(tx, step.entries(), step.keepsKeys());
                    advance(tx, step, true);
                    deliveries.forEach(d -> done.add(d.receipt()));
                    return;
                } catch (FeedChangedException e) {
                    throw e;
                } catch (Throwable t) {
                    EngineSupport.rethrowFatal(t);
                    if (!isolates || interrupted.getAsBoolean()) {
                        throw t;
                    }
                    // Perhaps the database failed, and not an entry: only one that fails by itself is to blame
                }
            }
            List<Delivery<E, R>> parts = deliveries;
            accepted = 0;
            ingested = 0;
            if (!feed.acknowledged()) { // the filter may need the whole page
                parts = feed.filter(step.entries()).stream().map(Page::<E, R>delivery).toList();
                accepted = parts.size();
                filtered = true;
            }
            try (FeedTx tx = new FeedTx(dataSource, engine, row.replayId(), feed.acknowledged())) {
                if (parts.size() > 1) {
                    halves(tx, parts);
                } else if (!parts.isEmpty()) {
                    attempt(tx, parts);
                }
                if (halt == null) {
                    advance(tx, step, true);
                } else {
                    FeedStep<E> before = done.isEmpty() && rejected.isEmpty() ? null
                        : feed.acknowledged() ? step : step.until(feed, row, Objects.requireNonNull(last));
                    if (before == null) {
                        throw halt;
                    }
                    advance(tx, before, false);
                }
            }
        }

        @SuppressWarnings("unchecked")
        private static <E, R> Delivery<E, R> delivery(E entry) {
            return Delivery.of(entry, (R) entry);
        }

        /** Handles entries, or their halves if that fails, until those that fail are alone. */
        private void attempt(FeedTx tx, List<Delivery<E, R>> part) throws Exception {
            Exception failure = null;
            if (part.stream().allMatch(Delivery::decoded)) {
                int before = accepted;
                FeedTx.Mark mark = tx.mark();
                try {
                    handle(tx, part.stream().map(Delivery::entry).toList(), true);
                    part.forEach(d -> done(d, done));
                    return;
                } catch (Throwable t) {
                    if (interrupted.getAsBoolean()) {
                        throw t;
                    }
                    failure = EngineSupport.asException(t);
                    accepted = before;
                    tx.undo(mark);
                }
            }
            if (part.size() > 1) {
                halves(tx, part);
            } else {
                giveUp(tx, part.getFirst(), failure);
            }
        }

        private void halves(FeedTx tx, List<Delivery<E, R>> part) throws Exception {
            attempt(tx, part.subList(0, part.size() / 2));
            if (halt == null) {
                attempt(tx, part.subList(part.size() / 2, part.size()));
            }
        }

        /** Rejects an entry, if that is allowed, or halts on it. */
        private void giveUp(FeedTx tx, Delivery<E, R> poison, @Nullable Exception failure) throws Exception {
            Exception cause = failure != null ? failure : Objects.requireNonNull(poison.failure());
            String error = truncate(!feed.acknowledged() ? cause.toString() : "delivery " + poison.receipt()
                + (poison.decoded() ? " failed to filter or route: " : " can't be decoded: ") + cause);
            String where = feed.name() + "/" + row.partition();
            if (feed.options().poisonPolicy() == PoisonPolicy.DEAD_LETTER) {
                log.error("Feed {}: {}; rejecting it (DEAD_LETTER)", where, error, cause);
            } else if (skipped.size() < row.skips()) {
                skipped.add(error);
                log.warn("Feed {}: {}; rejecting it as allowed by skipFailing", where, error, cause);
            } else {
                log.error("Feed {} halted: {}. It retries with backoff; deploy a fix, or call skipFailing() to reject it",
                    where, error, cause);
                halt = cause;
                detail = error;
                return;
            }
            if (poison.decoded()) {
                feed.deadLetter(poison.entry(), cause, new FeedContext(row.reads(), tx));
                tx.push();
            }
            done(poison, rejected);
        }

        private void done(Delivery<E, R> delivery, List<R> how) {
            how.add(delivery.receipt());
            last = delivery.decoded() ? delivery.entry() : null;
        }

        /** Runs entries through the feed and pushes the tasks that gives. */
        private void handle(FeedTx tx, List<E> entries, boolean keepKeys) throws Exception {
            List<E> kept = filtered ? entries : feed.filter(entries);
            accepted += filtered ? 0 : kept.size();
            feed.sendIfRelay(kept);
            List<E> unseen = unseen(tx, kept, keepKeys);
            if (!unseen.isEmpty()) {
                feed.handle(unseen, new FeedContext(row.reads(), tx));
                tx.push();
                ingested += unseen.size();
            }
        }

        private List<E> unseen(FeedTx tx, List<E> entries, boolean keepKeys) throws SQLException {
            if (!feed.deduplicates() || row.isReplay()) {
                return entries;
            }
            List<@Nullable String> keys = new ArrayList<>(entries.size());
            entries.forEach(e -> keys.add(feed.dedupKey(e)));
            Set<String> unseen = new HashSet<>();
            for (String key : keys) {
                if (key != null) {
                    unseen.add(key);
                }
            }
            if (keepKeys && !unseen.isEmpty()) {
                unseen = store.claimKeys(tx.connection(), row, unseen, feed.dedupRefresh());
            }
            List<E> out = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                String key = keys.get(i);
                if (key == null || unseen.remove(key)) {
                    out.add(entries.get(i));
                }
            }
            return out;
        }

        private void advance(FeedTx tx, FeedStep<E> step, boolean healthy) throws SQLException {
            boolean allowed = skipped.isEmpty() || store.takeSkips(tx.connection(), row, skipped);
            FeedRow moved = allowed
                ? store.advance(tx.opened(), row, step, ingested, rejected.size(), healthy, tx.durable()) : null;
            if (moved == null) {
                throw new FeedChangedException("Changed while it was read: " + feed.name() + "/" + row.partition());
            }
            tx.commit();
            row = moved;
        }
    }

    @FunctionalInterface
    private interface Settle<R> {
        void accept(String lane, List<R> receipts) throws Exception;
    }

    private static String truncate(String text) {
        return text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH - 3) + "...";
    }
}
