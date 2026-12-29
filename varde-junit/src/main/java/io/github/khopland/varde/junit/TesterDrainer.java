package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Predicate;

import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;
import org.jspecify.annotations.Nullable;

/**
 * Coordinates worker quiescence, topic holds, draining, single-batch stepping, and simulated clock
 * movement across the {@link VardeEngine} instances attached to a {@link VardeTester}.
 */
final class TesterDrainer {

    private final List<VardeEngine> engines;
    private final @Nullable Consumer<Duration> clockAdvancer;
    private final @Nullable Runnable clockResetter;
    private final List<Runnable> clockListeners = new CopyOnWriteArrayList<>();
    private volatile boolean manualProcessing;

    TesterDrainer(
        List<VardeEngine> engines,
        @Nullable Consumer<Duration> clockAdvancer,
        @Nullable Runnable clockResetter
    ) {
        this.engines = engines;
        this.clockAdvancer = clockAdvancer;
        this.clockResetter = clockResetter;
    }

    void awaitIdle(Duration timeout) {
        awaitIdleInternal(null, timeout);
    }

    VardeAdmin.TopicStats drain(String topicName, Duration timeout) {
        Objects.requireNonNull(topicName, "topicName");
        return manualProcessing ? drainOnly(topicName, timeout) : drainUnheld(topicName, timeout);
    }

    VardeAdmin.TopicStats drainOnly(String topicName, Duration timeout) {
        Objects.requireNonNull(topicName, "topicName");
        long deadline = System.nanoTime() + timeout.toNanos();
        try (VardeTester.Hold _ = claimOnly(topicName, deadline, timeout)) {
            return drainUnheld(topicName, Duration.ofNanos(Math.max(1L, deadline - System.nanoTime())));
        }
    }

    VardeTester.Hold claimOnly(String topicName, Duration timeout) {
        return claimOnly(Objects.requireNonNull(topicName, "topicName"),
            System.nanoTime() + timeout.toNanos(), timeout);
    }

    int step(String name, Duration timeout) {
        Objects.requireNonNull(name, "topicName");
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeEngine runner = null;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(name)) {
                runner = engine;
                break;
            }
        }
        if (runner == null) {
            throw new IllegalStateException("No engine processes topic " + name);
        }
        Map<VardeEngine, @Nullable Predicate<String>> previous = new HashMap<>(engines.size() * 2);
        for (VardeEngine engine : engines) {
            previous.put(engine, engine.testHooks().setTopicHold(_ -> true));
        }
        try {
            while (!allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for in-flight Varde work before stepping " + name);
                }
                wakeAll();
                sleepQuietly(2);
            }
            runHousekeepingAll();
            if (runner.admin().topic(name).stats().ready() == 0) {
                return 0;
            }
            long before = runner.testHooks().claimedCount(name);
            runner.testHooks().grantStepPermit(name);
            while (runner.testHooks().stepPermitsLeft(name) > 0 || !allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    runner.testHooks().revokeStepPermits(name);
                    throw new AssertionError("Timed out stepping " + name + " after " + timeout);
                }
                sleepQuietly(1);
            }
            return Math.toIntExact(runner.testHooks().claimedCount(name) - before);
        } finally {
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(previous.get(engine));
            }
        }
    }

    void advanceClock(Duration delta) {
        Objects.requireNonNull(delta, "delta");
        Consumer<Duration> advancer = clockAdvancer;
        if (advancer == null) {
            throw new IllegalStateException("This VardeTester has no movable clock attached");
        }
        moveClock(advancer, delta);
    }

    void onClockMove(Runnable listener) {
        clockListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    boolean hasMovableClock() {
        return clockAdvancer != null;
    }

    void resetClock() {
        if (clockResetter != null) {
            clockResetter.run();
        }
    }

    void setManualProcessing(boolean enabled, Duration timeout) {
        this.manualProcessing = enabled;
        restoreBaseHold();
        if (enabled) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (!allQuiescent()) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for in-flight Varde work before manual processing");
                }
                wakeAll();
                sleepQuietly(5);
            }
        }
    }

    boolean isManualProcessing() {
        return manualProcessing;
    }

    void holdAll() {
        for (VardeEngine engine : engines) {
            engine.testHooks().setTopicHold(_ -> true);
        }
    }

    void restoreBaseHold() {
        Predicate<String> hold = baseHold();
        for (VardeEngine engine : engines) {
            engine.testHooks().setTopicHold(hold);
        }
    }

    void waitUntilQuiescent(long deadline, Duration timeout) {
        while (!allQuiescent()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for in-flight Varde work to finish before reset after " + timeout);
            }
            wakeAll();
            sleepQuietly(5);
        }
    }

    private @Nullable Predicate<String> baseHold() {
        return manualProcessing ? _ -> true : null;
    }

    private VardeAdmin.TopicStats drainUnheld(String topicName, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeEngine primary = engines.getFirst();
        VardeAdmin admin = primary.admin();

        while (true) {
            long remainingNanos = Math.max(1L, deadline - System.nanoTime());
            awaitIdleInternal(topicName, Duration.ofNanos(remainingNanos));

            VardeAdmin.TopicStats stats = admin.topic(topicName).stats();
            if (isPaused(admin, topicName)) {
                return stats;
            }
            boolean hasClaimable = stats.ready() > 0 && primary.testHooks().hasClaimableReadyWork(topicName);
            // Not for a signal, which only the test can send, or whose timeout it can let pass
            boolean waitsForTime = stats.scheduled() > 0 && primary.testHooks().nextScheduledRun(topicName).isPresent();
            if (!hasClaimable && stats.active() == 0 && !waitsForTime) {
                if (stats.ready() > 0 || stats.scheduled() > 0) {
                    // Ready tasks may have been claimed or completed between admin.stats() and
                    // hasClaimableReadyWork(), and scheduled ones promoted; re-read so we never return a stale snapshot.
                    VardeAdmin.TopicStats recheck = admin.topic(topicName).stats();
                    if (!recheck.equals(stats)) {
                        continue;
                    }
                }
                return stats;
            }
            if (hasClaimable && stats.active() == 0) {
                Optional<Duration> gateDefer = earliestGateDeferDelay(topicName);
                if (gateDefer.isPresent()) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError("Timed out draining claim-gated tasks on " + topicName + ": " + stats);
                    }
                    Duration delta = gateDefer.get();
                    passTime(delta, delta.plusMillis(1), deadline, false);
                    continue;
                }
            }
            if (hasClaimable || stats.active() > 0) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out draining " + topicName + ": " + stats);
                }
                wakeAll();
                sleepQuietly(10);
                continue;
            }

            Optional<VardeEngine.NextScheduledRun> nextOpt = primary.testHooks().nextScheduledRun(topicName);
            if (nextOpt.isEmpty()) {
                continue;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining scheduled tasks on " + topicName + ": " + stats);
            }
            VardeEngine.NextScheduledRun next = nextOpt.get();
            Duration delta = Duration.between(next.dbNow(), next.nextRunAt());
            passTime(delta, delta.isNegative() ? Duration.ofMillis(1) : delta.plusMillis(1), deadline, true);
        }
    }

    /**
     * Lets {@code delta} pass for due work: moves the simulated clock by {@code clockStep} when one is attached,
     * otherwise sleeps about {@code delta} (at least 10 ms, at most until {@code deadline}) and wakes the workers,
     * running housekeeping first if {@code housekeeping}.
     */
    private void passTime(Duration delta, Duration clockStep, long deadline, boolean housekeeping) {
        Consumer<Duration> advancer = clockAdvancer;
        if (advancer != null) {
            moveClock(advancer, clockStep);
            return;
        }
        long sleepMs = Math.min(Math.max(10L, delta.toMillis() + 5L),
            Math.max(10L, (deadline - System.nanoTime()) / 1_000_000L));
        sleepQuietly(sleepMs);
        if (housekeeping) {
            runHousekeepingAll();
        }
        wakeAll();
    }

    private void moveClock(Consumer<Duration> advancer, Duration delta) {
        advancer.accept(delta);
        for (Runnable listener : clockListeners) {
            listener.run();
        }
        runHousekeepingAll();
        wakeAll();
    }

    private VardeTester.Hold claimOnly(String allowed, long deadline, Duration timeout) {
        Map<VardeEngine, @Nullable Predicate<String>> previous = new HashMap<>(engines.size() * 2);
        VardeTester.Hold hold = new VardeTester.Hold(() -> {
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(previous.get(engine));
            }
            if (isHeldEverywhere(allowed)) {
                long releaseDeadline = System.nanoTime() + timeout.toNanos();
                while (anyBusy(allowed)) {
                    if (System.nanoTime() > releaseDeadline) {
                        throw new AssertionError("Timed out re-holding topic " + allowed + " after " + timeout);
                    }
                    sleepQuietly(1);
                }
            }
        });
        try {
            for (VardeEngine engine : engines) {
                previous.put(engine, engine.testHooks().setTopicHold(_ -> true));
            }
            while (anyInFlightOtherThan(allowed)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out holding back topics other than " + allowed + " after " + timeout);
                }
                sleepQuietly(5);
            }
            for (VardeEngine engine : engines) {
                engine.testHooks().setTopicHold(name -> !name.equals(allowed));
            }
            return hold;
        } catch (RuntimeException | Error e) {
            hold.close();
            throw e;
        }
    }

    private boolean allQuiescent() {
        for (VardeEngine engine : engines) {
            if (!engine.testHooks().isQuiescent()) {
                return false;
            }
        }
        return true;
    }

    private void awaitIdleInternal(@Nullable String focusedTopic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        VardeAdmin admin = engines.getFirst().admin();

        while (true) {
            long activityBefore = totalActivity();
            runHousekeepingAll();
            wakeAll();
            // A worker that is woken before it is done looking for tasks starts over. Where that takes longer than the time
            // between two wake-ups it would never be idle, so that time doubles as long as nothing happens
            long activity = activityBefore;
            long pauseMs = 10;
            long nextWake = System.nanoTime();

            while (anyBusyUnheld(focusedTopic) || hasRunnableWork(admin, focusedTopic)) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out waiting for Varde to become idle"
                        + (focusedTopic != null ? " on topic " + focusedTopic : "") + " after " + timeout);
                }
                if (totalActivity() != activity) {
                    activity = totalActivity();
                    pauseMs = 10;
                }
                if (System.nanoTime() - nextWake >= 0) {
                    wakeAll();
                    nextWake = System.nanoTime() + pauseMs * 1_000_000;
                    pauseMs = Math.min(2 * pauseMs, 1_000);
                }
                sleepQuietly(10);
            }

            if (totalActivity() == activityBefore && !anyBusyUnheld(focusedTopic)) {
                return;
            }
        }
    }

    private boolean hasRunnableWork(VardeAdmin admin, @Nullable String focusedTopic) {
        if (focusedTopic != null) {
            if (isHeldEverywhere(focusedTopic) || isPaused(admin, focusedTopic)) {
                return false;
            }
            VardeAdmin.TopicStats stats = admin.topic(focusedTopic).stats();
            if (stats.active() > 0) {
                return true;
            }
            if (stats.ready() == 0) {
                return false;
            }
            if (!hasUnheldWorker(focusedTopic) && admin.cluster().nodes().stream()
                .noneMatch(node -> node.alive() && node.topics().contains(focusedTopic))) {
                throw new AssertionError("No running node handles topic " + focusedTopic + ", so its " + stats.ready()
                    + " ready task(s) would never run. Register a handler for it, or use assertPushed to check what was pushed.");
            }
            return hasClaimableOrClaimedWork(admin, focusedTopic);
        }
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            if (info.paused() || !hasUnheldWorker(info.name())) {
                continue;
            }
            VardeAdmin.TopicStats stats = admin.topic(info.name()).stats();
            if (stats.active() > 0 || (stats.ready() > 0 && hasClaimableOrClaimedWork(admin, info.name()))) {
                return true;
            }
        }
        return false;
    }

    /** For a topic that had ready tasks a moment ago. */
    private boolean hasClaimableOrClaimedWork(VardeAdmin admin, String topicName) {
        return (!isDeferredEverywhere(topicName) && engines.getFirst().testHooks().hasClaimableReadyWork(topicName))
            // Nothing to claim may mean that a worker has just claimed it, and has not counted that yet
            || admin.topic(topicName).stats().active() > 0;
    }

    private boolean isDeferredEverywhere(String topicName) {
        boolean hasUnheld = false;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                hasUnheld = true;
                if (engine.testHooks().claimGateDeferDelay(topicName).isEmpty()) {
                    return false;
                }
            }
        }
        return hasUnheld;
    }

    private Optional<Duration> earliestGateDeferDelay(String topicName) {
        Duration earliest = null;
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                Optional<Duration> delay = engine.testHooks().claimGateDeferDelay(topicName);
                if (delay.isEmpty()) {
                    return Optional.empty();
                }
                if (earliest == null || delay.get().compareTo(earliest) < 0) {
                    earliest = delay.get();
                }
            }
        }
        return Optional.ofNullable(earliest);
    }

    private boolean hasUnheldWorker(String topicName) {
        for (VardeEngine engine : engines) {
            if (engine.processingTopicNames().contains(topicName) && !engine.isTopicHeld(topicName)) {
                return true;
            }
        }
        return false;
    }

    private boolean isHeldEverywhere(String topicName) {
        for (VardeEngine engine : engines) {
            if (!engine.isTopicHeld(topicName)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isPaused(VardeAdmin admin, String topicName) {
        for (VardeAdmin.TopicInfo info : admin.cluster().topics()) {
            if (info.name().equals(topicName)) {
                return info.paused();
            }
        }
        throw new IllegalArgumentException("There is no topic " + topicName + ", only "
            + admin.cluster().topics().stream().map(VardeAdmin.TopicInfo::name).sorted().toList());
    }

    private boolean anyBusyUnheld(@Nullable String focusedTopic) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasBusyUnheldWorkers(focusedTopic)) {
                return true;
            }
        }
        return false;
    }

    private boolean anyBusy(String topicName) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasBusyWorkers(topicName)) {
                return true;
            }
        }
        return false;
    }

    private boolean anyInFlightOtherThan(String allowedTopic) {
        for (VardeEngine engine : engines) {
            if (engine.testHooks().hasInFlightWorkersOtherThan(allowedTopic)) {
                return true;
            }
        }
        return false;
    }

    private long totalActivity() {
        long sum = 0;
        for (VardeEngine engine : engines) {
            sum += engine.testHooks().totalActivityCount();
        }
        return sum;
    }

    private void runHousekeepingAll() {
        for (VardeEngine engine : engines) {
            engine.runHousekeepingOnce();
        }
    }

    private void wakeAll() {
        for (VardeEngine engine : engines) {
            engine.testHooks().wakeAllWorkers();
        }
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting in VardeTester", e);
        }
    }
}
