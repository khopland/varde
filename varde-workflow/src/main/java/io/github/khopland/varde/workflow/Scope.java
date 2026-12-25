package io.github.khopland.varde.workflow;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/** The values that a run's steps have produced. A branch that must keep its values to itself has a scope of its own. */
final class Scope {

    /** A value that is decoded when a step asks for it. */
    @FunctionalInterface
    interface Encoded {
        @Nullable Object decode(Workflow.Key<?> key);
    }

    private final @Nullable Scope parent;
    private final Map<String, Object> values = new ConcurrentHashMap<>();
    private final Set<Thread> running = new HashSet<>();
    private volatile boolean stopped;

    Scope(@Nullable Scope parent) {
        this.parent = parent;
    }

    void put(String slot, Object value) {
        values.put(slot, value);
    }

    void putAll(Scope other) {
        values.putAll(other.values);
    }

    @SuppressWarnings("unchecked")
    <C> @Nullable C get(Workflow.Key<C> key) {
        Object value = values.get(key.slot());
        if (value instanceof Encoded encoded) {
            value = encoded.decode(key);
            if (value != null) {
                values.put(key.slot(), value);
            }
        }
        return value == null && parent != null ? parent.get(key) : (C) value;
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
