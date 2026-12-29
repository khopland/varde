package io.github.khopland.varde.junit;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Function;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.EngineTestHooks;
import io.github.khopland.varde.engine.TaskProbe;
import io.github.khopland.varde.engine.VardeEngine;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;
import org.opentest4j.TestAbortedException;

/**
 * Manages fault injection ({@code failNext}), at-least-once redelivery simulation ({@code deliverTwice} /
 * {@code assertIdempotent}), chaos runs, and task probes for {@link VardeTester}.
 */
final class TesterFaults {

    private final List<VardeEngine> engines;
    private final Set<String> deliverTwiceTopics = ConcurrentHashMap.newKeySet();
    private final Set<Long> alreadyLostTaskIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Queue<Throwable>> injectedFailures = new ConcurrentHashMap<>();
    private final Function<String, @Nullable Throwable> failureInjector = this::nextInjectedFailure;
    private final AtomicBoolean probing = new AtomicBoolean();
    private final AtomicInteger runs = new AtomicInteger();

    TesterFaults(List<VardeEngine> engines) {
        this.engines = engines;
    }

    void attach() {
        for (VardeEngine engine : engines) {
            engine.testHooks().setFailureInjector(failureInjector);
        }
    }

    void detach() {
        for (VardeEngine engine : engines) {
            engine.testHooks().clearFailureInjector(failureInjector);
        }
    }

    void clearBeforeReset() {
        deliverTwiceTopics.clear();
        injectedFailures.clear();
        updateLoseCommitPredicate();
    }

    void clearAlreadyLost() {
        alreadyLostTaskIds.clear();
    }

    void deliverTwice(String topicName) {
        deliverTwiceTopics.add(Objects.requireNonNull(topicName, "topicName"));
        updateLoseCommitPredicate();
    }

    void deliverOnce(String topicName) {
        deliverTwiceTopics.remove(Objects.requireNonNull(topicName, "topicName"));
        updateLoseCommitPredicate();
    }

    <T> VardeAdmin.TaskSummary runWithSimulatedCrashBeforeCommit(
        VardeTester tester,
        TesterAssertions assertions,
        TaskDraft<T> draft
    ) {
        Objects.requireNonNull(draft, "draft");
        String topic = draft.topicName();
        boolean alreadyTwice = !deliverTwiceTopics.add(topic);
        updateLoseCommitPredicate();
        PushResult pushed;
        try {
            pushed = engines.getFirst().push(draft);
            if (pushed.status() != PushResult.Status.ENQUEUED) {
                throw new AssertionError("Task '" + draft.identifier() + "' on '" + topic + "' was " + pushed.status()
                    + " with a task that was there already, so it can't be checked for idempotency; push a new identifier");
            }
            tester.drain(topic);
        } finally {
            if (!alreadyTwice) {
                deliverOnce(topic);
            }
        }
        VardeAdmin.TaskSummary task = assertions.task(topic, draft.identifier());
        if (!alreadyLostTaskIds.contains(pushed.taskId())) {
            throw new AssertionError("Task '" + draft.identifier() + "' on '" + topic + "' never reached its commit, so "
                + "no crash could be simulated; it is " + task.state()
                + (task.lastError() != null ? " (lastError=" + task.lastError() + ")" : ""));
        }
        return assertions.assertState(topic, draft.identifier(), "succeeded");
    }

    <T> VardeAdmin.TaskSummary assertIdempotent(
        VardeTester tester,
        TesterAssertions assertions,
        TaskDraft<T> draft,
        Executable check
    ) {
        Objects.requireNonNull(check, "check");
        VardeAdmin.TaskSummary task = runWithSimulatedCrashBeforeCommit(tester, assertions, draft);
        try {
            check.execute();
        } catch (Throwable failure) {
            throw new AssertionError("Task '" + draft.identifier() + "' on '" + draft.topicName()
                + "' is not idempotent: after a crash just before its commit and a second delivery, " + failure.getMessage(),
                failure);
        }
        return task;
    }

    void failNext(String topicName, int count, Throwable failure) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(failure, "failure");
        if (count < 0) {
            throw new IllegalArgumentException("count must be >= 0");
        }
        Queue<Throwable> queue = injectedFailures.computeIfAbsent(topicName, _ -> new ConcurrentLinkedQueue<>());
        for (int i = 0; i < count; i++) {
            queue.add(failure);
        }
    }

    int pendingInjectedFailures(String topicName) {
        Queue<Throwable> queue = injectedFailures.get(Objects.requireNonNull(topicName, "topicName"));
        return queue == null ? 0 : queue.size();
    }

    int nextRun() {
        return runs.incrementAndGet();
    }

    ChaosReport withChaos(Chaos chaos, Executable test) {
        ChaosProbe.State state = new ChaosProbe.State(Objects.requireNonNull(chaos, "chaos"));
        try {
            probed(node -> new ChaosProbe(state, node), Objects.requireNonNull(test, "test"));
        } catch (TestAbortedException e) {
            throw e;
        } catch (Throwable t) {
            throw new AssertionError(t.getMessage() + "\n\n" + state.report() + "\nTo repeat it, use Chaos.seeded(" + chaos.seed
                + "L) or -D" + Chaos.SEED_PROPERTY + "=" + chaos.seed, t);
        }
        return state.report();
    }

    void probed(Function<EngineTestHooks, TaskProbe> probe, Executable work) throws Throwable {
        if (!probing.compareAndSet(false, true)) {
            throw new IllegalStateException("A crash test or withChaos(...) is at work already, and one can't run in another");
        }
        JdbcObserver.begin();
        try {
            engines.forEach(engine -> engine.testHooks().setProbe(probe.apply(engine.testHooks())));
            work.execute();
        } finally {
            engines.forEach(engine -> engine.testHooks().setProbe(null));
            JdbcObserver.end();
            probing.set(false);
        }
    }

    private boolean shouldLoseCommit(String topic, List<Long> taskIds) {
        if (!deliverTwiceTopics.contains(topic)) {
            return false;
        }
        boolean anyFirstTime = false;
        for (Long id : taskIds) {
            anyFirstTime |= alreadyLostTaskIds.add(id);
        }
        return anyFirstTime;
    }

    private void updateLoseCommitPredicate() {
        BiPredicate<String, List<Long>> predicate = deliverTwiceTopics.isEmpty() ? null : this::shouldLoseCommit;
        for (VardeEngine engine : engines) {
            engine.testHooks().setLoseCommitPredicate(predicate);
        }
    }

    private @Nullable Throwable nextInjectedFailure(String topic) {
        Queue<Throwable> queue = injectedFailures.get(topic);
        return queue == null ? null : queue.poll();
    }
}
