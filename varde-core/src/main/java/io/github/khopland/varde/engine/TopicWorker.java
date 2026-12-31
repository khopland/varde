package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin.ConcurrencyOverride;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimGate;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Runs one topic's tasks on this node. It has a few slots, each a loop that commits what finished, claims into the room
 * that left and starts what it claimed. A handler gets a thread per task, a batch handler runs on the slot's own.
 */
final class TopicWorker<T> {

    /** How long a slot waits for the rest of a claim to finish, so that one round trip commits them together. */
    private static final long GRACE_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    /** How long after its push a task that this node cannot read may still be from a deploy that rolls out. */
    static final Duration UNREADABLE_WAIT = TaskRunner.UNREADABLE_WAIT;

    /** A slot that may not take more looks again after this long, unless something wakes it, as a new limit does. */
    private static final Duration UNTIL_CHANGED = Duration.ofHours(1);

    private final VardeEngine engine;
    /** Changes if a failover loses the topic, and it gets another one. */
    volatile int topicId;
    final String topic;
    final TopicOptions options;
    final boolean synchronousCommit;
    /** As the database has it; other nodes may have changed it. */
    volatile int ordering;
    volatile boolean laneBlocking;
    /** How many tasks, or batches of a batch handler, run here at once. */
    private volatile int concurrency;
    /** The most tasks one claim fetches. */
    private volatile int batchSize;
    /** Current runtime override followed from the database, or null when using code defaults. */
    private volatile @Nullable ConcurrencyOverride runtimeOverride;
    private volatile int liveNodes = 1;
    private volatile int nodeRank;
    /** Tasks from their claim until their commit. */
    final AtomicInteger inFlight = new AtomicInteger();
    final AtomicLong claims = new AtomicLong();
    final AtomicLong completions = new AtomicLong();
    private volatile boolean stopping;

    private final ClaimGateCoordinator gates;
    private final List<ClaimContextRegistration<?>> contexts;
    private final TaskRunner<T> runner;
    private final Committer<T> committer;
    private final List<Slot> slots = new ArrayList<>();

    private final ReentrantLock lock = new ReentrantLock();
    // Guarded by lock, like the slots' own state
    private final ArrayDeque<Slot> idle = new ArrayDeque<>();
    private long wakeUps;
    private long gateWakeUps;
    private long nextPollAt;
    /** When to poll at the latest, as nanoTime, because another node was told of a task; 0 if none was. */
    private long pollBy;
    /** The last of the wake-ups that only this node got, and the last that a claim has answered, as {@link #wakeUps} counts. */
    private long alone;
    private long answered;
    /** A claim that started after so many wake-ups left nothing, so the next one is for the next wake-up. */
    private long gotAllAt = -1;
    private @Nullable Executor executor;
    /** The limit was lowered, and slots may still run more than it gives them. Until they don't, the others have less room. */
    private boolean lowered;

    TopicWorker(
        VardeEngine engine, int topicId, String topic, TopicOptions options, @Nullable TaskHandler<T> handler,
        @Nullable BatchHandler<T> batchHandler, PayloadCodec<T> codec, List<ClaimGate> gates,
        List<ClaimContextRegistration<?>> contexts
    ) {
        this.engine = engine;
        this.topicId = topicId;
        this.topic = topic;
        this.options = options;
        this.ordering = Codes.of(options.ordering());
        this.laneBlocking = options.laneBlocking() != LaneBlocking.NONE;
        this.synchronousCommit = engine.synchronousCommit(topic);
        this.gates = new ClaimGateCoordinator(gates, topic);
        this.contexts = contexts;
        this.runner = new TaskRunner<>(engine, topic, options, handler, batchHandler, codec, contexts);
        this.committer = new Committer<>(engine, this);
        this.concurrency = options.concurrency();
        this.batchSize = options.batchSize();
    }

    void start(Executor executor) {
        lock.lock();
        try {
            this.executor = executor;
            addSlots();
        } finally {
            lock.unlock();
        }
    }

    /** Starts the slots that the concurrency needs. Those that it no longer needs stay, and claim nothing. */
    private void addSlots() {
        while (executor != null && allowance(slots.size()) > 0) {
            Slot slot = new Slot(slots.size());
            slots.add(slot);
            executor.execute(slot);
        }
    }

    /** How many tasks the slot with this number may run at once. */
    private int allowance(int slot) {
        int each = batchSize;
        return takesBatches() ? slot < concurrency ? each : 0 : (int) Math.clamp(concurrency - (long) slot * each, 0L, each);
    }

    /** What the slot may run at once now: less than its allowance as long as others run more than theirs. */
    private int roomFor(Slot slot) {
        int allowance = allowance(slot.index);
        if (!lowered) {
            return allowance;
        }
        boolean over = false;
        int left = concurrency;
        for (Slot each : slots) {
            int uses = each.uses();
            over |= uses > allowance(each.index);
            if (each != slot) {
                left -= takesBatches() ? Math.min(uses, 1) : uses;
            }
        }
        lowered = over;
        return takesBatches() ? left > 0 ? allowance : 0 : Math.clamp(left, 0, allowance);
    }

    /** Lets the slots look again that had less room than their allowance. */
    private void roomLeft() {
        if (lowered) {
            gateWakeUps++;
            slots.stream().filter(slot -> slot.wantsRoom).forEach(Slot::signal);
        }
    }

    int concurrency() {
        return concurrency;
    }

    int batchSize() {
        return batchSize;
    }

    @Nullable ConcurrencyOverride runtimeOverride() {
        return runtimeOverride;
    }

    /** Fair-share per-node ceiling from a cluster-wide cap across {@code liveNodes} nodes. */
    static int fairShare(int globalMax, int liveNodes, int nodeRank) {
        int count = Math.max(1, liveNodes);
        int rank = Math.clamp(nodeRank, 0, count - 1);
        return globalMax / count + (rank < globalMax % count ? 1 : 0);
    }

    /**
     * Follows the concurrency and batch-size override set in the database; {@code null} leaves everything to the code.
     *
     * @return {@code true} if the followed override (or live-node share for a {@code globalMax} override) changed
     */
    boolean applyOverride(@Nullable ConcurrencyOverride override, int liveNodes, int nodeRank) {
        int safeNodes = Math.max(1, liveNodes);
        int safeRank = Math.clamp(nodeRank, 0, safeNodes - 1);
        ConcurrencyOverride previous = this.runtimeOverride;
        int previousNodes = this.liveNodes;
        int previousRank = this.nodeRank;
        this.runtimeOverride = override;
        this.liveNodes = safeNodes;
        this.nodeRank = safeRank;

        boolean overrideChanged = !Objects.equals(previous, override)
            || (override != null && override.globalMax() != null
                && (previousNodes != safeNodes || previousRank != safeRank));

        int perNodeCap = override != null && override.perNode() != null ? override.perNode() : options.concurrency();
        int newConcurrency = override != null && override.globalMax() != null
            ? Math.max(1, Math.min(perNodeCap, fairShare(override.globalMax(), safeNodes, safeRank)))
            : perNodeCap;
        int newBatchSize = override != null && override.batchSize() != null ? override.batchSize() : options.batchSize();

        if ((newConcurrency == concurrency && newBatchSize == batchSize) || isStopping()) {
            return overrideChanged;
        }
        if (newConcurrency != concurrency && newBatchSize != batchSize) {
            VardeEngine.log.info(
                "Topic {} runs up to {} at once (batch size {}) on this node from now on, instead of {} (batch size {})",
                topic, newConcurrency, newBatchSize, concurrency, batchSize);
        } else if (newConcurrency != concurrency) {
            VardeEngine.log.info("Topic {} runs up to {} at once on this node from now on, instead of {}",
                topic, newConcurrency, concurrency);
        } else {
            VardeEngine.log.info("Topic {} claims up to {} per batch on this node from now on, instead of {}",
                topic, newBatchSize, batchSize);
        }
        lock.lock();
        try {
            lowered |= newConcurrency < concurrency || newBatchSize != batchSize;
            concurrency = newConcurrency;
            batchSize = newBatchSize;
            addSlots();
            wakeAll();
        } finally {
            lock.unlock();
        }
        return overrideChanged;
    }

    void stop() {
        stopping = true;
        wakeAll();
    }

    boolean isStopping() {
        return stopping || engine.isStopping();
    }

    boolean mayClaim() {
        return !stopping && engine.mayClaim();
    }

    PayloadCodec<T> codec() {
        return runner.codec();
    }

    boolean hasContexts() {
        return !contexts.isEmpty();
    }

    boolean takesBatches() {
        return runner.takesBatches();
    }

    /** Tasks were put back on the queue, perhaps ahead of those that this node claimed last. */
    void startOver() {
        committer.startOver();
    }

    /** From now on it runs the tasks of the topic with this id. */
    void moveTo(int topic) {
        topicId = topic;
        startOver();
        wakeAll();
    }

    /** There may be a task to claim: gives one idle slot the chance. */
    void wake() {
        lock.lock();
        try {
            wakeUps++;
            wakeIdleSlot();
        } finally {
            lock.unlock();
        }
    }

    /** Only this node was told that there is a task. If no slot can look for it, or one takes all it can, others are told. */
    void wakeAlone() {
        lock.lock();
        try {
            wake();
            alone = wakeUps;
            passOnIfStuck(false);
        } finally {
            lock.unlock();
        }
    }

    private void passOnIfStuck(boolean tookSome) {
        if (alone > answered && slots.stream().allMatch(slot -> slot.stuck)) {
            answered = alone;
            engine.wakeUps.passOn(topicId, tookSome);
        }
    }

    /** Another node was told of a task. Looks at this nanoTime whether it is still there. */
    void pollBy(long at) {
        lock.lock();
        try {
            if (pollBy == 0) {
                pollBy = at;
            }
            if (!idle.isEmpty() && pollBy - nextPollAt < 0) {
                nextPollAt = pollBy;
                engine.idlePoll.dueAt(nextPollAt);
            }
        } finally {
            lock.unlock();
        }
    }

    private void wakeIdleSlot() {
        Slot slot = idle.poll();
        if (slot != null) {
            slot.signal();
        }
    }

    /** Wakes every slot, also the ones that a claim gate, a pause or a test holds back. */
    void wakeAll() {
        lock.lock();
        try {
            wakeUps++;
            gateWakeUps++;
            idle.clear();
            slots.forEach(Slot::signal);
        } finally {
            lock.unlock();
        }
    }

    /** When {@link IdlePoll} is to look for tasks, as nanoTime, if a slot waits for any. */
    OptionalLong nextPoll() {
        lock.lock();
        try {
            return idle.isEmpty() ? OptionalLong.empty() : OptionalLong.of(nextPollAt);
        } finally {
            lock.unlock();
        }
    }

    /** Returns after which task the poll is to look. */
    long startPoll(long now) {
        lock.lock();
        try {
            nextPollAt = now + EngineSupport.micros(pollInterval()) * 1_000L;
            pollBy = 0;
        } finally {
            lock.unlock();
        }
        return committer.startPoll();
    }

    void polled(long after, boolean found) {
        committer.polled(after, found);
        if (found) {
            wake();
        }
    }

    /** Whether any slot does something else than wait for tasks. */
    boolean isBusy() {
        lock.lock();
        try {
            return inFlight.get() > 0 || committer.isBusy() || slots.stream().anyMatch(slot -> !slot.parked);
        } finally {
            lock.unlock();
        }
    }

    /** Whether handlers use all the room that the topic has. */
    boolean isFull() {
        return inFlight.get() >= (long) concurrency * (takesBatches() ? batchSize : 1);
    }

    /** When claim gates let the topic claim again, if they hold back every slot. */
    Optional<Instant> gatedUntil() {
        Instant now = engine.now();
        lock.lock();
        try {
            List<Slot> used = slots.stream().filter(slot -> allowance(slot.index) > 0).toList();
            return inFlight.get() == 0 && used.stream().allMatch(s -> s.gatedUntil != null && s.gatedUntil.isAfter(now))
                ? used.stream().map(s -> Objects.requireNonNull(s.gatedUntil)).min(Instant::compareTo) : Optional.empty();
        } finally {
            lock.unlock();
        }
    }

    Duration pollInterval() {
        return engine.isListening() ? options.effectiveListeningPollInterval() : options.pollInterval();
    }

    /** What an exception makes of a task. An interrupt counts as the cancel request, deadline or stop that caused it. */
    Decision failure(@Nullable ActiveTaskHandle<T> task, BatchDeadline deadline, Throwable t) {
        return runner.failure(task, deadline, t);
    }

    /** What a slot waits for besides its running tasks. */
    private enum Wait {
        FINISHED_TASKS,
        /** Also for a new limit, which may give the slot more room. */
        FINISHED_TASKS_OR_LIMIT,
        WAKE_UP_OR_POLL,
        /** Also for a new limit. */
        GATE_OR_TIMEOUT
    }

    private final class Slot implements Runnable, TaskRunner.Finisher<T> {

        private final int index;
        /** The contexts of the batch that runs; only the slot's thread uses this. */
        private @Nullable TaskContexts<T> claimContexts;

        // Guarded by lock
        private final Condition changed = lock.newCondition();
        private final Set<ActiveTaskHandle<T>> running = new LinkedHashSet<>();
        private final List<ActiveTaskHandle<T>> finished = new ArrayList<>();
        private long startedAt;
        private boolean signalled;
        private boolean parked;
        /** It waits for something else than a wake-up, or for nothing any more. */
        private boolean stuck;
        private boolean exited;
        private @Nullable Instant gatedUntil;
        /** So many tasks may run here once the claim that is under way is done. */
        private int claimingUpTo;
        private boolean wantsRoom;

        Slot(int index) {
            this.index = index;
        }

        private int uses() {
            return Math.max(running.size(), claimingUpTo);
        }

        private void claimingUpTo(int tasks) {
            int before = uses();
            claimingUpTo = tasks;
            if (uses() < before) {
                roomLeft();
            }
        }

        private void signal() {
            signalled = true;
            parked = exited;
            changed.signal();
        }

        @Override
        public void run() {
            Thread.currentThread().setName("varde-" + topic + "-" + index);
            boolean going = true;
            while (going) {
                try {
                    going = turn();
                } catch (Throwable e) { // whatever it is, a slot that ends would leave the topic with less room for good
                    engine.lease.suspectLost = true;
                    if (!isStopping()) {
                        VardeEngine.log.warn("Worker on topic {} failed: {}", topic, e.toString());
                        EngineSupport.sleepQuietly(Math.min(options.pollInterval().toMillis(), 500L));
                    }
                }
            }
            lock.lock();
            try {
                exited = true;
                parked = true;
                stuck = true;
                passOnIfStuck(false);
            } finally {
                lock.unlock();
            }
        }

        /** One round of the loop; returns false when the slot is done for good. */
        private boolean turn() {
            List<ActiveTaskHandle<T>> done;
            int allowed;
            int free;
            boolean empty;
            boolean nothingNew;
            long wakeUpsSeen;
            long gateWakeUpsSeen;
            lock.lock();
            try {
                boolean takes = contexts.isEmpty() || running.isEmpty(); // contexts see their whole batch at once
                done = takes ? List.copyOf(finished) : List.of();
                finished.removeAll(done);
                allowed = roomFor(this);
                wantsRoom = allowed < allowance(index);
                free = Math.max(0, allowed - running.size()); // more than allowed run on if the limit was lowered
                empty = running.isEmpty();
                claimingUpTo(free > 0 ? allowed : 0);
                wakeUpsSeen = wakeUps;
                gateWakeUpsSeen = gateWakeUps;
                nothingNew = gotAllAt == wakeUps;
                gatedUntil = null;
            } finally {
                lock.unlock();
            }
            if (isStopping() && done.isEmpty() && empty) {
                return false;
            }
            if (!done.isEmpty()) {
                if (claimContexts != null) {
                    runner.applyContexts(claimContexts, done);
                }
                gates.batchFinished(done.size());
            }

            // Always listen for limit or batchSize changes while full so runtime increases take effect immediately
            Wait full = Wait.FINISHED_TASKS_OR_LIMIT;
            Wait wait = free > 0 || isStopping() ? Wait.FINISHED_TASKS : empty ? Wait.GATE_OR_TIMEOUT : full;
            Duration timeout = UNTIL_CHANGED;
            ClaimGateCoordinator.Grant grant = null;
            int limit = 0;
            long node = engine.lease.id;
            if (!isStopping() && free > 0 && (contexts.isEmpty() || empty)) {
                if (nothingNew && !done.isEmpty() && engine.isListening()
                        && done.stream().noneMatch(task -> Committer.mayBeReadyAgain(task.decision))) {
                    wait = Wait.WAKE_UP_OR_POLL; // a claim that comes with the commit would find nothing
                    timeout = pollInterval();
                } else if (!mayClaim() || engine.testHooks.holdsClaim(topic)) {
                    wait = Wait.GATE_OR_TIMEOUT;
                    timeout = options.pollInterval();
                } else {
                    grant = acquire(free);
                    Duration deferral = grant.deferDelay();
                    wait = deferral != null ? Wait.GATE_OR_TIMEOUT : Wait.WAKE_UP_OR_POLL;
                    timeout = deferral == null ? pollInterval() : deferral.isZero() ? Duration.ofMillis(1) : deferral;
                    limit = grant.limit();
                    if (deferral != null && !deferral.isZero()) {
                        gatedUntil = engine.now().plusNanos(EngineSupport.micros(deferral) * 1_000L);
                    }
                }
            }

            Committer.Turn turn = Committer.Turn.NONE;
            try {
                List<ActiveTaskHandle<T>> ours = stillOurs(committer.withoutCompleted(done), node);
                if (limit > 0 || !ours.isEmpty()) {
                    turn = committer.turn(ours, claimContexts, limit);
                }
            } finally {
                if (grant != null) {
                    grant.release(turn.claimed().size());
                }
                release(done);
            }
            if (isStopping() && !turn.claimed().isEmpty()) {
                giveBack(turn.claimed());
                return true;
            }
            if (turn.gotAll()) {
                lock.lock();
                try {
                    gotAllAt = Math.max(gotAllAt, wakeUpsSeen);
                } finally {
                    lock.unlock();
                }
            }
            boolean more = limit > 0 && !turn.drained();
            if (more && turn.claimed().size() == limit) {
                lock.lock();
                try {
                    wakeIdleSlot(); // it may find more, and must not wait for a handler that runs on this thread
                } finally {
                    lock.unlock();
                }
                wait = full;
            }
            // The claim got to less than there is, or a gate allowed less than there is room for
            boolean again = more && turn.claimed().size() < free;
            start(turn.claimed(), node); // may run the handler, so nothing after this may hold on to the encoded payloads
            if (again) {
                return true;
            }
            await(wait, wait == Wait.WAKE_UP_OR_POLL ? wakeUpsSeen : gateWakeUpsSeen, timeout, turn);
            return true;
        }

        /** Leaves out what this node claimed before it lost its lease, or before a failover, since that runs again or is gone. */
        private List<ActiveTaskHandle<T>> stillOurs(List<ActiveTaskHandle<T>> done, long node) {
            boolean mayCommit = engine.mayCommit();
            if (mayCommit && done.stream().allMatch(task -> task.node == node && !task.replaced)) {
                return done;
            }
            Map<Boolean, List<ActiveTaskHandle<T>>> ours =
                done.stream().collect(Collectors.partitioningBy(task -> mayCommit && task.node == node && !task.replaced));
            committer.abandon(Objects.requireNonNull(ours.get(false)));
            return Objects.requireNonNull(ours.get(true));
        }

        private void giveBack(List<ClaimedRow> claimed) {
            try {
                committer.giveBack(claimed);
            } finally {
                gates.batchFinished(claimed.size());
            }
        }

        private ClaimGateCoordinator.Grant acquire(int free) {
            try {
                return gates.acquire(free);
            } catch (Throwable e) {
                VardeEngine.log.warn("ClaimGate failed on topic {}: {}", topic, e.toString());
                return gates.refused(Duration.ofMillis(500));
            }
        }

        /** Lets go of tasks that were committed, or lost. */
        private void release(List<ActiveTaskHandle<T>> done) {
            if (done.isEmpty()) {
                return;
            }
            boolean lost = false;
            for (ActiveTaskHandle<T> task : done) {
                if (task.needsTransaction()) {
                    task.closeStaged(new VardeException("Staged push was not committed"));
                }
                engine.activeTasks.remove(task.id(), task); // not a later attempt, which this node may have claimed too
                lost |= task.lost;
            }
            if (lost) { // only now, since a look does not see what is among the active tasks
                engine.lease.suspectLost = true;
            }
            inFlight.addAndGet(-done.size());
            completions.addAndGet(done.size());
            TaskContexts<T> open = claimContexts;
            claimContexts = null;
            if (open != null) {
                open.close();
            }
        }

        /** If the claim of this turn knows of tasks that it went by, this slot looks again soon, by itself. */
        private void await(Wait wait, long wakeUpsSeen, Duration timeout, Committer.Turn turn) {
            lock.lock();
            try {
                claimingUpTo(0);
                long start = System.nanoTime();
                long limit = EngineSupport.micros(timeout) * 1_000L;
                long patience = turn.passed() ? Math.min(limit, committer.nanosUntilStartOver()) : wait == Wait.GATE_OR_TIMEOUT ? limit : Long.MAX_VALUE;
                if (wait == Wait.WAKE_UP_OR_POLL) {
                    if (wakeUps != wakeUpsSeen) {
                        return; // something came after the claim had looked
                    }
                    answered = wakeUpsSeen;
                    nextPollAt = start + limit;
                    if (pollBy != 0 && pollBy - nextPollAt < 0) {
                        nextPollAt = pollBy;
                    }
                    idle.add(this);
                    engine.idlePoll.dueAt(nextPollAt);
                } else if (wait != Wait.FINISHED_TASKS && gateWakeUps != wakeUpsSeen) {
                    return;
                } else {
                    stuck = true;
                    passOnIfStuck(!turn.claimed().isEmpty());
                }
                signalled = false;
                while (true) {
                    long now = System.nanoTime();
                    long left = Long.MAX_VALUE;
                    if (!finished.isEmpty()) {
                        left = running.isEmpty() ? 0 : contexts.isEmpty() ? startedAt + grace(wait) - now : left;
                    }
                    if (wait != Wait.FINISHED_TASKS) {
                        if (signalled || isStopping()) {
                            return;
                        }
                        left = Math.min(left, patience == Long.MAX_VALUE ? patience : start + patience - now);
                    }
                    if (running.isEmpty() && (wait == Wait.FINISHED_TASKS || wait == Wait.FINISHED_TASKS_OR_LIMIT)) {
                        return;
                    }
                    if (left <= 0) {
                        return;
                    }
                    parked = running.isEmpty();
                    if (left == Long.MAX_VALUE) {
                        changed.await();
                    } else {
                        changed.awaitNanos(left);
                    }
                }
            } catch (InterruptedException e) {
                if (engine.lifecycle.forcedStop) { // also those that the node gave up on when it lost its lease
                    running.forEach(ActiveTaskHandle::interruptForForcedStop);
                }
            } finally {
                parked = false;
                stuck = false;
                idle.remove(this);
                lock.unlock();
            }
        }

        /** How long after the start of a claim's tasks those that have finished wait for the others. */
        private long grace(Wait wait) {
            if (isStopping()) {
                return 0;
            }
            // A slot that wants more tasks doesn't wait for long, since what has finished takes up room
            boolean mayWait = wait == Wait.WAKE_UP_OR_POLL && finished.stream().noneMatch(task -> task.row.priority() > 0);
            return mayWait ? Math.max(GRACE_NANOS, EngineSupport.micros(options.batchWait()) * 1_000L) : GRACE_NANOS;
        }

        /** Runs what this node claimed under the id {@code node}, or a newer one. */
        private void start(List<ClaimedRow> rows, long node) {
            if (rows.isEmpty()) {
                return;
            }
            BatchDeadline deadline = new BatchDeadline(options.batchDeadline(), options.executionTimeout(), InstantSource.system());
            Instant claimedAt = engine.now();
            List<ActiveTaskHandle<T>> tasks = rows.stream()
                .map(row -> new ActiveTaskHandle<T>(engine, topic, row, node, runner.runEvent(row, claimedAt), deadline)).toList();
            for (ActiveTaskHandle<T> task : tasks) {
                task.committer = committer;
                ActiveTaskHandle<?> before = engine.activeTasks.put(task.id(), task);
                if (before != null) {
                    before.replaced = true;
                    before.interrupt();
                }
            }
            if (engine.lease.id != node) { // the lease got lost meanwhile, so these may run elsewhere
                tasks.forEach(task -> engine.activeTasks.remove(task.id(), task));
                giveBack(rows);
                return;
            }
            claims.addAndGet(tasks.size());
            inFlight.addAndGet(tasks.size());
            lock.lock();
            try {
                running.addAll(tasks);
                startedAt = System.nanoTime();
            } finally {
                lock.unlock();
            }
            if (engine.eventsEnabled) {
                engine.emit(new TaskEvent.Claimed(topic, tasks.stream().map(t -> Objects.requireNonNull(t.run)).toList()));
            }
            List<ActiveTaskHandle<T>> runnable = new ArrayList<>(tasks.size());
            for (int i = 0; i < tasks.size(); i++) {
                if (runner.decode(tasks.get(i), rows.get(i), this)) {
                    runnable.add(tasks.get(i));
                }
            }
            if (runnable.isEmpty()) {
                return;
            }
            if (!contexts.isEmpty()) {
                TaskContexts<T> opened = new TaskContexts<>(topic, runnable);
                claimContexts = opened;
                if (!runner.openContexts(opened, runnable, deadline, this)) {
                    return;
                }
            }
            runner.dispatch(runnable, batchSize, deadline, this);
        }

        @Override
        public void finish(List<ActiveTaskHandle<T>> tasks, Decision decision) {
            for (ActiveTaskHandle<T> task : tasks) {
                task.decision = runner.classify(task.ended(decision));
            }
            lock.lock();
            try {
                for (ActiveTaskHandle<T> task : tasks) {
                    running.remove(task);
                    finished.add(task);
                }
                // Once one has finished, the slot waits for the others no longer than until graceUntil, by itself
                if (running.isEmpty() || finished.size() == tasks.size()) {
                    changed.signal();
                }
                roomLeft();
            } finally {
                lock.unlock();
            }
        }
    }
}
