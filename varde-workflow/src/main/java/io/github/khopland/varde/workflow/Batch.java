package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.concurrent.Semaphore;

/** Runs that execute at the same time, each on threads of its own. */
final class Batch {

    /** Around the scopes of all runs. */
    final Scope scope = new Scope(null);
    /** Limits how many steps execute at the same time. */
    final Semaphore permits;

    Batch(int stepConcurrency) {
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
}
