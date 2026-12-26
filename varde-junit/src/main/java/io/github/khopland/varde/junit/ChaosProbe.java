package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.engine.EngineTestHooks;
import io.github.khopland.varde.junit.CrashProbe.Attempt;
import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;
import org.postgresql.util.PSQLState;

/** Does what a {@link Chaos} says to the tasks of one node. */
final class ChaosProbe implements JdbcProbe {

    private enum Kind { DUPLICATE, LOST_LEASE, LATE_START, JDBC_ERROR, JITTER }

    /**
     * How often a kind may hit one task, so that it gets done. The steps of a workflow count their failures, whichever
     * signal wakes the run, so errors from the database count for all tasks that have the same identifier.
     */
    private static final int MOST_PER_TASK = 2;
    private static final int MOST_LOST_LEASES = 3;
    private static final Pattern UUID = Pattern.compile("[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");

    /** What the probes of all nodes share. */
    static final class State {
        private final Chaos chaos;
        private final Map<String, AtomicInteger> hits = new ConcurrentHashMap<>();
        private final Map<String, Integer> ids = new ConcurrentHashMap<>();
        private final Map<String, List<Long>> tasks = new ConcurrentHashMap<>();
        private final Map<Attempt, AtomicInteger> calls = new ConcurrentHashMap<>();
        private final Map<Attempt, Fate> fates = new ConcurrentHashMap<>();
        private final Set<Attempt> disturbed = ConcurrentHashMap.newKeySet();
        private final AtomicInteger lostLeases = new AtomicInteger();
        private final List<String> injected = new ArrayList<>();

        State(Chaos chaos) {
            this.chaos = chaos;
        }

        synchronized ChaosReport report() {
            return new ChaosReport(chaos.seed, injected);
        }

        private synchronized void did(Task<?> task, String what) {
            injected.add(what + " (attempt " + task.claimToken() + " of task '" + task.identifier() + "' on '" + task.topic() + "')");
        }

        /** What the task is called in every run of the test. Ids that are made up as it runs become numbers. */
        private synchronized String identifier(Task<?> task) {
            return task.topic() + "/" + UUID.matcher(task.identifier())
                .replaceAll(id -> "#" + ids.computeIfAbsent(id.group(), _ -> ids.size() + 1));
        }

        /** Also which of the tasks with this identifier it is: the signals to a workflow all have that of its run. */
        private synchronized String name(Task<?> task) {
            String identifier = identifier(task);
            List<Long> same = tasks.computeIfAbsent(identifier, _ -> new ArrayList<>());
            if (!same.contains(task.id())) {
                same.add(task.id());
            }
            return identifier + "/" + same.indexOf(task.id());
        }

        /** The same number each time for the same seed, task, attempt and call. */
        private long roll(Kind kind, Task<?> task, int call) {
            String name = kind + " " + name(task);
            long hash = JdbcJitter.mix(chaos.seed);
            for (int i = 0; i < name.length(); i++) {
                hash = JdbcJitter.mix(hash ^ name.charAt(i));
            }
            return JdbcJitter.mix(JdbcJitter.mix(hash ^ task.claimToken()) ^ call);
        }

        private boolean hits(Kind kind, double probability, Task<?> task, int call) {
            return (roll(kind, task, call) >>> 11) * 0x1.0p-53 < probability
                && hits.computeIfAbsent(kind + " " + (kind == Kind.JDBC_ERROR ? identifier(task) : name(task)), _ -> new AtomicInteger()).incrementAndGet() <= MOST_PER_TASK;
        }
    }

    private final State state;
    private final EngineTestHooks node;

    ChaosProbe(State state, EngineTestHooks node) {
        this.state = state;
        this.node = node;
    }

    @Override
    public @Nullable Duration postpone(Task<?> task) {
        Chaos chaos = state.chaos;
        if (state.hits(Kind.LATE_START, chaos.lateStarts, task, 0)) {
            Duration later = Duration.ofMillis(1 + Long.remainderUnsigned(state.roll(Kind.LATE_START, task, 1), chaos.latest.toMillis()));
            state.did(task, "late by " + later.toMillis() + " ms");
            return later;
        }
        if (state.hits(Kind.LOST_LEASE, chaos.lostLeases, task, 0) && state.lostLeases.incrementAndGet() <= MOST_LOST_LEASES) {
            state.did(task, "the node lost its lease");
            node.loseLease();
        }
        return null;
    }

    @Override
    public void before(List<Task<?>> tasks, JdbcObserver.Call call) throws SQLException {
        if (CallSite.isVarde()) {
            return;
        }
        Task<?> task = tasks.getFirst();
        Attempt attempt = Attempt.of(task);
        int number = state.calls.computeIfAbsent(attempt, _ -> new AtomicInteger()).incrementAndGet();
        long jitter = state.chaos.jitter.toNanos();
        if (jitter > 0) {
            JdbcJitter.park(state.roll(Kind.JITTER, task, number), jitter);
        }
        if (state.hits(Kind.JDBC_ERROR, state.chaos.jdbcErrors, task, number)) {
            tasks.forEach(each -> state.disturbed.add(Attempt.of(each)));
            state.did(task, "deadlock at JDBC call " + number + (call.sql() == null ? ", a commit" : ""));
            throw new SQLTransactionRollbackException("deadlock detected (injected by chaos with seed " + state.chaos.seed + ")",
                PSQLState.DEADLOCK_DETECTED.getState());
        }
    }

    @Override
    public void reached(List<Task<?>> tasks, @Nullable String place) {}

    @Override
    public Fate commit(Task<?> task, Decision decision) {
        return state.fates.computeIfAbsent(Attempt.of(task), attempt -> {
            if (decision instanceof Decision.Retry && state.disturbed.contains(attempt)) {
                return Fate.LOST; // so that the failure is not the task's own
            }
            if (state.hits(Kind.DUPLICATE, state.chaos.duplicates, task, 0)) {
                state.did(task, "lost the commit");
                return Fate.LOST;
            }
            return Fate.KEPT;
        });
    }
}
