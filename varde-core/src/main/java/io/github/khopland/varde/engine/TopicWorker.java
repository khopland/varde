package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.UnreadablePayloadException;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimGate;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;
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
    static final Duration UNREADABLE_WAIT = Duration.ofHours(1);

    /** A slot that may not take more looks again after this long, unless something wakes it, as a new limit does. */
    private static final Duration UNTIL_CHANGED = Duration.ofHours(1);

    private static final String FORCED_STOP = "This node stopped before the handler was done";

    private final VardeEngine engine;
    /** Changes if a failover loses the topic, and it gets another one. */
    volatile int topicId;
    final String topic;
    final TopicOptions options;
    final boolean synchronousCommit;
    /** As the database has it; other nodes may have changed it. */
    volatile int ordering;
    volatile boolean laneBlocking;
    /** How many tasks, or batches of a batch handler, run here at once. It is 0 if a limit for the cluster leaves none for this node. */
    private volatile int concurrency;
    final @Nullable TopicHealthWindow health;
    /** Tasks from their claim until their commit. */
    final AtomicInteger inFlight = new AtomicInteger();
    final AtomicLong claims = new AtomicLong();
    final AtomicLong completions = new AtomicLong();
    private volatile boolean stopping;

    private final @Nullable TaskHandler<T> handler;
    private final @Nullable BatchHandler<T> batchHandler;
    private final PayloadCodec<T> codec;
    private final ClaimGateCoordinator gates;
    private final List<BatchContextRegistration<?>> contexts;
    private final Committer<T> committer;
    private final ThreadFactory taskThreads;
    private final List<Slot> slots = new ArrayList<>();

    private final ReentrantLock lock = new ReentrantLock();
    // Guarded by lock, like the slots' own state
    private final ArrayDeque<Slot> idle = new ArrayDeque<>();
    private long wakeUps;
    private long gateWakeUps;
    private long nextPollAt;
    private @Nullable Executor executor;
    /** The limit was lowered, and slots may still run more than it gives them. Until they don't, the others have less room. */
    private boolean lowered;

    TopicWorker(
        VardeEngine engine, int topicId, String topic, TopicOptions options, @Nullable TaskHandler<T> handler,
        @Nullable BatchHandler<T> batchHandler, PayloadCodec<T> codec, List<ClaimGate> gates,
        List<BatchContextRegistration<?>> contexts
    ) {
        this.engine = engine;
        this.topicId = topicId;
        this.topic = topic;
        this.options = options;
        this.ordering = options.ordering().code();
        this.laneBlocking = options.laneBlocking() != LaneBlocking.NONE;
        this.synchronousCommit = engine.synchronousCommit(topic);
        this.health = options.healthPolicy() != null ? new TopicHealthWindow(options.healthPolicy().failureWindow()) : null;
        this.handler = handler;
        this.batchHandler = batchHandler;
        this.codec = codec;
        this.gates = new ClaimGateCoordinator(gates, topic);
        this.contexts = contexts;
        this.committer = new Committer<>(engine, this);
        this.taskThreads = Thread.ofVirtual().name("varde-" + topic + "-task-", 0).factory();
        this.concurrency = options.concurrency();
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
        int each = options.batchSize();
        return batchHandler != null ? slot < concurrency ? each : 0 : (int) Math.clamp(concurrency - (long) slot * each, 0L, each);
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
                left -= batchHandler != null ? Math.min(uses, 1) : uses;
            }
        }
        lowered = over;
        return batchHandler != null ? left > 0 ? allowance : 0 : Math.clamp(left, 0, allowance);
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

    /**
     * Follows what the database says about the topic. A limit for the whole cluster is shared out: each of the {@code nodes}
     * that run the topic gets as much as the others, and the {@code before} of them that come first get what is left over.
     */
    void limit(@Nullable Integer perNode, @Nullable Integer cluster, int nodes, int before) {
        int limit = perNode != null ? perNode : options.concurrency();
        Integer all = cluster != null ? cluster : options.clusterConcurrency();
        if (all != null) {
            int sharing = Math.max(nodes, 1);
            limit = Math.min(limit, all / sharing + (before < all % sharing ? 1 : 0));
        }
        if (limit == concurrency || isStopping()) {
            return;
        }
        VardeEngine.log.info("Topic {} runs up to {} at once on this node from now on, instead of {}", topic, limit, concurrency);
        lock.lock();
        try {
            lowered |= limit < concurrency;
            concurrency = limit;
            addSlots();
            wakeAll();
        } finally {
            lock.unlock();
        }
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
        return codec;
    }

    boolean takesBatches() {
        return batchHandler != null;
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
        return inFlight.get() >= (long) concurrency * (batchHandler != null ? options.batchSize() : 1);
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

    private Decision classify(Decision decision) {
        return decision instanceof Decision.Retry r && r.counted() && r.retryAfter() == null ? classify(r.cause()) : decision;
    }

    private Decision classify(Throwable cause) {
        return switch (options.retryPolicy().classify(cause)) {
            case DEAD_LETTER -> Decision.deadLetter(cause);
            case NOT_COUNTED -> Decision.retryUncounted(cause);
            case COUNTED -> Decision.retry(cause);
        };
    }

    /** What a failure makes of a task, unless this node interrupted it to stop: then it runs again as if it never had. */
    private Decision classifyUnlessStopped(Throwable cause) {
        return engine.lifecycle.forcedStop ? Decision.retryUncounted(Duration.ZERO, new VardeException(FORCED_STOP, cause)) : classify(cause);
    }

    /** What a handler returned, where a retry may be its way to pass on the interrupt of a forced stop. */
    private Decision returned(@Nullable ActiveTaskHandle<T> task, BatchDeadline deadline, Decision decision) {
        if (!engine.lifecycle.forcedStop || !(decision instanceof Decision.Retry r) || !r.counted()) {
            return decision;
        }
        return r.retryAfter() != null ? Decision.retryUncounted(r.retryAfter(), r.cause()) : failure(task, deadline, r.cause());
    }

    /** What an exception makes of a task. An interrupt counts as the cancel request, deadline or stop that caused it. */
    Decision failure(@Nullable ActiveTaskHandle<T> task, BatchDeadline deadline, Throwable t) {
        if (t instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
            if (task != null && task.isCancelRequested()) {
                return Decision.cancelled();
            }
            if (deadline.isPassed()) {
                return classify(deadline.exceeded(t));
            }
        }
        return classifyUnlessStopped(t);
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

    private final class Slot implements Runnable {

        private final int index;
        /** The contexts of the batch that runs; only the slot's thread uses this. */
        private @Nullable TaskContexts<T> batchContexts;

        // Guarded by lock
        private final Condition changed = lock.newCondition();
        private final Set<ActiveTaskHandle<T>> running = new LinkedHashSet<>();
        private final List<ActiveTaskHandle<T>> finished = new ArrayList<>();
        private long graceUntil;
        private boolean signalled;
        private boolean parked;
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
                gatedUntil = null;
            } finally {
                lock.unlock();
            }
            if (isStopping() && done.isEmpty() && empty) {
                return false;
            }
            if (!done.isEmpty()) {
                applyContexts(done);
                gates.batchFinished(done.size());
            }

            // A slot that has all the room it can ever have needs to hear of nothing but its own tasks
            Wait full = allowed == options.batchSize() ? Wait.FINISHED_TASKS : Wait.FINISHED_TASKS_OR_LIMIT;
            Wait wait = free > 0 || isStopping() ? Wait.FINISHED_TASKS : empty ? Wait.GATE_OR_TIMEOUT : full;
            Duration timeout = UNTIL_CHANGED;
            ClaimGateCoordinator.Grant grant = null;
            int limit = 0;
            long node = engine.lease.id;
            if (!isStopping() && free > 0 && (contexts.isEmpty() || empty)) {
                if (!mayClaim() || engine.testHooks.holdsClaim(topic)) {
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

            Committer.Turn turn = new Committer.Turn(List.of(), true, false);
            try {
                List<ActiveTaskHandle<T>> ours = stillOurs(done, node);
                if (limit > 0 || !ours.isEmpty()) {
                    turn = committer.turn(ours, batchContexts, limit);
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
            await(wait, wait == Wait.WAKE_UP_OR_POLL ? wakeUpsSeen : gateWakeUpsSeen, timeout, turn.passed());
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
            TaskContexts<T> open = batchContexts;
            batchContexts = null;
            if (open != null) {
                open.close();
            }
        }

        /** {@code passed}: the claim knows of tasks that it went by, so this slot looks again soon, by itself. */
        private void await(Wait wait, long wakeUpsSeen, Duration timeout, boolean passed) {
            lock.lock();
            try {
                claimingUpTo(0);
                long start = System.nanoTime();
                long limit = EngineSupport.micros(timeout) * 1_000L;
                long patience = passed ? Math.min(limit, committer.nanosUntilStartOver()) : wait == Wait.GATE_OR_TIMEOUT ? limit : Long.MAX_VALUE;
                if (wait == Wait.WAKE_UP_OR_POLL) {
                    if (wakeUps != wakeUpsSeen) {
                        return; // something came after the claim had looked
                    }
                    nextPollAt = start + limit;
                    idle.add(this);
                    engine.idlePoll.dueAt(nextPollAt);
                } else if (wait != Wait.FINISHED_TASKS && gateWakeUps != wakeUpsSeen) {
                    return;
                }
                signalled = false;
                while (true) {
                    long now = System.nanoTime();
                    long left = Long.MAX_VALUE;
                    if (!finished.isEmpty()) {
                        left = running.isEmpty() ? 0 : contexts.isEmpty() ? graceUntil - now : left;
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
                running.forEach(ActiveTaskHandle::interrupt); // a forced shutdown
            } finally {
                parked = false;
                idle.remove(this);
                lock.unlock();
            }
        }

        /** Runs what this node claimed under the id {@code node}, or a newer one. */
        private void start(List<ClaimedRow> rows, long node) {
            if (rows.isEmpty()) {
                return;
            }
            BatchDeadline deadline = new BatchDeadline(options.batchDeadline(), options.executionTimeout(), InstantSource.system());
            Instant claimedAt = engine.now();
            List<ActiveTaskHandle<T>> tasks = rows.stream()
                .map(row -> new ActiveTaskHandle<T>(engine, topic, row, node, run(row, claimedAt), deadline)).toList();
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
                graceUntil = System.nanoTime() + GRACE_NANOS;
            } finally {
                lock.unlock();
            }
            if (engine.eventsEnabled) {
                engine.emit(new TaskEvent.Claimed(topic, tasks.stream().map(t -> Objects.requireNonNull(t.run)).toList()));
            }
            List<ActiveTaskHandle<T>> runnable = new ArrayList<>(tasks.size());
            for (int i = 0; i < tasks.size(); i++) {
                if (decode(tasks.get(i), rows.get(i))) {
                    runnable.add(tasks.get(i));
                }
            }
            if (runnable.isEmpty() || !openContexts(runnable, deadline)) {
                return;
            }
            if (batchHandler != null) {
                runBatch(batchHandler, runnable, deadline);
            } else if (options.batchSize() == 1) { // or else a higher limit would have to wait for this handler
                run(runnable.getFirst());
            } else {
                for (ActiveTaskHandle<T> task : runnable) {
                    taskThreads.newThread(() -> run(task)).start();
                }
                return;
            }
            clearInterrupt();
        }

        /** An interrupt meant for a handler must not reach the commit that follows on this thread. */
        private void clearInterrupt() {
            if (!engine.closed) {
                var _ = Thread.interrupted();
            }
        }

        private TaskEvent.@Nullable Run run(ClaimedRow row, Instant claimedAt) {
            return engine.eventsEnabled ? new TaskEvent.Run(topic, row.taskId(), row.identifier(), row.claimToken(),
                row.failures(), row.createdAt(), claimedAt, row.parentId(), row.rootId(), row.headers(), OnceResults.hide(row.systemMeta()))
                : null;
        }

        private boolean decode(ActiveTaskHandle<T> task, ClaimedRow row) {
            Throwable injected = engine.testHooks.injectedFailure(topic);
            if (injected != null) {
                finish(List.of(task), Decision.retry(injected));
                return false;
            }
            Duration later = engine.testHooks.postponed(task);
            if (later != null) {
                finish(List.of(task), Decision.later(later));
                return false;
            }
            try {
                VersionedCodec.checkUnversioned(codec, row.contentType());
                task.payload = row.payload() != null ? codec.decode(row.payload(), row.contentType()) : null;
                return true;
            } catch (Throwable t) {
                finish(List.of(task), unreadable(row, t));
                return false;
            }
        }

        /** A newer version of the application may have pushed it, so a young task waits for a node that can read it. */
        private Decision unreadable(ClaimedRow row, Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                return Decision.retryUncounted(t);
            }
            Duration age = Duration.between(row.createdAt(), engine.now());
            var reg = engine.topics.get(topic);
            String targetType = reg != null ? reg.payloadType().toString() : "(unknown)";
            String storedContentType = row.contentType() != null ? row.contentType() : "(none)";
            Decision decision = classify(new UnreadablePayloadException(
                EngineDiagnostics.unreadablePayload(topic, row.taskId(), age, storedContentType,
                    codec.contentType(), codec.getClass().getSimpleName(), targetType, t), t));
            if (decision instanceof Decision.Retry retry && retry.counted() && age.compareTo(UNREADABLE_WAIT) < 0) {
                // As long as it has waited, up to a minute
                return Decision.retryUncounted(Duration.ofMillis(Math.clamp(age.toMillis(), 1_000L, 60_000L)), retry.cause());
            }
            return decision;
        }

        private boolean openContexts(List<ActiveTaskHandle<T>> tasks, BatchDeadline deadline) {
            if (contexts.isEmpty()) {
                return true;
            }
            TaskContexts<T> opened = new TaskContexts<>(topic, tasks);
            batchContexts = opened;
            Thread current = Thread.currentThread();
            tasks.forEach(task -> task.attach(current, false));
            try {
                opened.open(contexts);
                return true;
            } catch (Throwable t) {
                finish(tasks, failure(null, deadline, t));
                return false;
            } finally {
                tasks.forEach(ActiveTaskHandle::detach);
            }
        }

        private void applyContexts(List<ActiveTaskHandle<T>> done) {
            TaskContexts<T> open = batchContexts;
            if (open == null) {
                return;
            }
            BatchDeadline deadline = done.getFirst().deadline;
            Thread current = Thread.currentThread();
            done.forEach(task -> task.attach(current, false));
            try {
                Committer.<@Nullable Void, Exception>committing(() -> {
                    open.apply(override -> classify(returned(null, deadline, override)));
                    return null;
                });
            } catch (Throwable t) {
                Decision failure = failure(null, deadline, t);
                done.forEach(task -> task.decision = Decision.merge(Objects.requireNonNull(task.decision), failure));
            } finally {
                done.forEach(ActiveTaskHandle::detach);
                clearInterrupt();
            }
        }

        private void run(ActiveTaskHandle<T> task) {
            long start = System.nanoTime();
            task.attach(Thread.currentThread(), true);
            VardeObserver.Scope scope = task.openScope();
            Decision decision;
            try {
                decision = TopicScope.call(engine, task, () ->
                    Objects.requireNonNull(Objects.requireNonNull(handler).handle(task), "handler returned null Decision"));
                decision = returned(task, task.deadline, decision);
                Throwable cause = decision instanceof Decision.Retry r ? r.cause()
                    : decision instanceof Decision.DeadLetter d ? d.cause() : null;
                if (cause != null) {
                    engine.observe(() -> scope.onError(cause));
                }
            } catch (Throwable t) {
                engine.observe(() -> scope.onError(t));
                decision = failure(task, task.deadline, t);
            }
            engine.observe(scope::close);
            task.detach();
            task.durationNanos = System.nanoTime() - start;
            finish(List.of(task), decision);
        }

        private void runBatch(BatchHandler<T> batch, List<ActiveTaskHandle<T>> tasks, BatchDeadline deadline) {
            long start = System.nanoTime();
            Thread current = Thread.currentThread();
            tasks.forEach(task -> task.attach(current, tasks.size() == 1));
            FailureLogs logs = engine.config.failureLogs();
            AttemptLog log = logs != null ? new AttemptLog(logs) : null;
            tasks.forEach(task -> task.batchLog = log);
            VardeObserver.Scope scope = openBatchScope(tasks);
            Map<Long, Decision> decisions = Map.of();
            Throwable error = null;
            try {
                decisions = Objects.requireNonNull(TopicScope.callWithOwner(engine, () ->
                    TopicScope.callWithLog(log, () -> batch.handle(Collections.unmodifiableList(tasks)))), "handler returned no decisions");
            } catch (Throwable t) {
                engine.observe(() -> scope.onError(t));
                error = t;
            }
            engine.observe(scope::close);
            long duration = System.nanoTime() - start;
            for (ActiveTaskHandle<T> task : tasks) {
                Decision decision = decisions.get(task.id());
                Throwable cause = error != null ? error : decision instanceof Decision.Retry r
                    && r.cause() instanceof InterruptedException && (task.isCancelRequested() || deadline.isPassed()) ? r.cause() : null;
                task.durationNanos = duration;
                finish(List.of(task), cause != null ? failure(task, deadline, cause)
                    : decision != null ? returned(task, deadline, decision) : Decision.success());
            }
            tasks.forEach(ActiveTaskHandle::detach);
        }

        private VardeObserver.Scope openBatchScope(List<ActiveTaskHandle<T>> tasks) {
            if (tasks.size() == 1) {
                return tasks.getFirst().openScope();
            }
            return !engine.eventsEnabled ? VardeObserver.Scope.NOOP : engine.observed(VardeObserver.Scope.NOOP,
                () -> engine.config.observer().openBatchExecutionScope(
                    topic, List.copyOf(tasks), tasks.stream().map(ActiveTaskHandle::systemMeta).toList()));
        }

        private void finish(List<ActiveTaskHandle<T>> tasks, Decision decision) {
            Decision classified = classify(decision);
            lock.lock();
            try {
                for (ActiveTaskHandle<T> task : tasks) {
                    task.decision = classified;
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
