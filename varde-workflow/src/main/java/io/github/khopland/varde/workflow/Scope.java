package io.github.khopland.varde.workflow;

import java.util.HashSet;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/** Where code of a run runs, so that it can be stopped: a branch that may be stopped on its own has a scope of its own. */
final class Scope {

    private final @Nullable Scope parent;
    private final Set<Thread> running = new HashSet<>();
    private volatile boolean stopped;

    Scope(@Nullable Scope parent) {
        this.parent = parent;
    }

    /** Interrupts the code that runs in this scope, and tells it not to begin with anything else. */
    synchronized void stop() {
        stopped = true;
        running.forEach(Thread::interrupt);
    }

    boolean isStopped() {
        return stopped || (parent != null && parent.isStopped());
    }

    /** Runs code that {@link #stop} may interrupt, here or in a scope around this one. */
    <R extends @Nullable Object> R running(ScopedValue.CallableOp<R, Exception> code) throws Exception {
        Thread thread = Thread.currentThread();
        enter(thread);
        try {
            return code.call();
        } finally {
            leave(thread);
        }
    }

    /** The thread runs code that {@link #stop} may interrupt, until it leaves. */
    void enter(Thread thread) {
        synchronized (this) {
            running.add(thread);
            if (stopped) {
                thread.interrupt();
            }
        }
        if (parent != null) {
            parent.enter(thread);
        }
    }

    void leave(Thread thread) {
        synchronized (this) {
            running.remove(thread);
        }
        if (parent != null) {
            parent.leave(thread);
        }
    }
}
