package io.github.khopland.varde.junit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * Counts the places where a node could die while it runs some tasks, and lets it die at one of them. From then on, that
 * attempt reaches neither the database nor anything that {@link CrashPoints} knows of. The attempts after it run freely.
 */
final class CrashProbe implements JdbcProbe {

    /** An attempt to run a task. */
    record Attempt(long task, int claim) {
        static Attempt of(Task<?> task) {
            return new Attempt(task.id(), task.claimToken());
        }
    }

    private final Predicate<Task<?>> target;
    private final int crashAt;
    private final Set<Attempt> dead = ConcurrentHashMap.newKeySet();
    private final List<CrashReport.Point> points = new ArrayList<>();
    private int reached;
    private CrashReport.@Nullable Point crash;

    /** Dies at the point with this number, or if it is 0, at none. */
    CrashProbe(Predicate<Task<?>> target, int crashAt) {
        this.target = target;
        this.crashAt = crashAt;
    }

    /** What came before the crash, or if there was none, all points. */
    synchronized List<CrashReport.Point> points() {
        return List.copyOf(points);
    }

    synchronized CrashReport.@Nullable Point crash() {
        return crash;
    }

    @Override
    public void before(List<Task<?>> tasks, JdbcObserver.Call call) {
        jdbc(tasks, "before ", call);
    }

    @Override
    public void after(List<Task<?>> tasks, JdbcObserver.Call call) {
        jdbc(tasks, "after ", call);
    }

    private void jdbc(List<Task<?>> tasks, String when, JdbcObserver.Call call) {
        checkAlive(tasks);
        if (!CallSite.isVarde()) { // that has names of its own for what it does
            reached(tasks, when + (call.sql() == null ? "a commit" : shorten(call.sql())));
        }
    }

    private static String shorten(String sql) {
        String line = sql.strip().replaceAll("\\s+", " ");
        return line.length() <= 100 ? line : line.substring(0, 100) + "…";
    }

    @Override
    public void reached(List<Task<?>> tasks, @Nullable String place) {
        checkAlive(tasks);
        if (place != null && isLast(tasks, place, CallSite.ofApplication())) {
            throw new SimulatedCrash(place);
        }
    }

    private void checkAlive(List<Task<?>> tasks) {
        if (tasks.stream().anyMatch(task -> dead.contains(Attempt.of(task)))) {
            throw new SimulatedCrash("before this");
        }
    }

    /** Whether the node of these tasks dies here. */
    private synchronized boolean isLast(List<Task<?>> tasks, String place, @Nullable String code) {
        Task<?> task = tasks.stream().filter(target).findFirst().orElse(null);
        if (task == null || crash != null) {
            return false;
        }
        CrashReport.Point point = new CrashReport.Point(++reached, place, code, task.topic(), task.identifier(), task.claimToken());
        points.add(point);
        if (reached != crashAt) {
            return false;
        }
        crash = point;
        tasks.forEach(each -> dead.add(Attempt.of(each)));
        return true;
    }

    @Override
    public Fate commit(Task<?> task, Decision decision) {
        return dead.contains(Attempt.of(task)) || isLast(List.of(task), "before the commit of the task", null)
            ? Fate.NODE_DIED : Fate.KEPT;
    }
}
