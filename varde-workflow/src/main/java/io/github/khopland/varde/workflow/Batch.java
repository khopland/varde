package io.github.khopland.varde.workflow;

import io.github.khopland.varde.workflow.Workflow.Context;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;

/**
 * Runs that execute at the same time, each on threads of its own. A run that gets to a batch step waits there until no
 * other run can still get to it; then one of them executes the step for all. The earliest step in the workflow goes first.
 */
final class Batch<I> {

    private record Place(int order, String path) {}

    final Context context = new Context();
    /** Around the scopes of all runs. */
    final Scope scope = new Scope(null);
    /** Limits how many steps execute at the same time. */
    final Semaphore permits;
    private final TreeMap<Place, List<Visit<I>>> waiting =
        new TreeMap<>(Comparator.comparingInt(Place::order).thenComparing(Place::path));
    /** The threads that do not wait at a batch step or for branches. */
    private int moving;

    Batch(int runs, int stepConcurrency) {
        this.moving = runs;
        this.permits = new Semaphore(stepConcurrency);
    }

    /** Runs each on a thread of its own. An interrupt stops them, but this still waits for them to end. */
    void execute(String name, List<Runnable> runs) throws InterruptedException {
        List<Thread> threads = runs.stream().map(run -> Thread.ofVirtual().name(name).start(run)).toList();
        boolean interrupted = false;
        for (Thread thread : threads) {
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                    scope.stop();
                }
            }
        }
        if (interrupted) {
            throw new InterruptedException("The batch was interrupted");
        }
    }

    synchronized void enter(int threads) {
        moving += threads;
    }

    synchronized void leave() {
        moving--;
        next();
    }

    /** Returns the runs for which the caller must execute the step, and then call {@link #done}, or none. */
    List<Visit<I>> meet(int order, Visit<I> visit) {
        synchronized (this) {
            waiting.computeIfAbsent(new Place(order, visit.path), _ -> new ArrayList<>()).add(visit);
            moving--;
            next();
        }
        return visit.turn.join();
    }

    private void next() {
        if (moving == 0 && !waiting.isEmpty()) {
            moving = 1;
            List<Visit<I>> group = waiting.pollFirstEntry().getValue();
            group.getFirst().turn.complete(group);
        }
    }

    void done(List<Visit<I>> group) {
        enter(group.size() - 1);
        group.forEach(visit -> visit.turn.complete(List.of()));
    }
}
