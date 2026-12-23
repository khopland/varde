package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.EngineSupport;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tells who waits for a run that it has finished. It hears at once of runs that finish on this node, and asks the
 * database for all others together, as long as anyone waits.
 */
final class RunWatcher {

    private static final Logger log = LoggerFactory.getLogger(RunWatcher.class);
    private static final long SHORTEST_MS = 20;
    private static final long LONGEST_MS = 250;

    private record Watch(CompletableFuture<Void> end, int watchers) {}

    private final RunStore store;
    private final Map<UUID, Watch> watches = new ConcurrentHashMap<>();
    private volatile long pauseMs = SHORTEST_MS;
    private @Nullable Thread poller;

    RunWatcher(RunStore store) {
        this.store = store;
    }

    /** Call {@link #unwatch} afterwards. */
    CompletableFuture<Void> watch(UUID run) {
        Watch watch = watches.merge(run, new Watch(new CompletableFuture<>(), 1),
            (known, _) -> new Watch(known.end(), known.watchers() + 1));
        pauseMs = SHORTEST_MS;
        synchronized (this) {
            if (poller == null) {
                poller = Thread.ofVirtual().name("varde-workflow-watch").start(this::poll);
            }
        }
        return watch.end();
    }

    void unwatch(UUID run) {
        watches.computeIfPresent(run, (_, watch) ->
            watch.watchers() == 1 ? null : new Watch(watch.end(), watch.watchers() - 1));
    }

    void finished(UUID run) {
        Watch watch = watches.get(run);
        if (watch != null) {
            watch.end().complete(null);
        }
    }

    private void poll() {
        while (true) {
            long pause = pauseMs;
            LockSupport.parkNanos(pause * 1_000_000);
            pauseMs = Math.min(LONGEST_MS, pause * 2);
            synchronized (this) {
                if (watches.isEmpty()) {
                    poller = null;
                    return;
                }
            }
            try {
                store.finished(List.copyOf(watches.keySet())).forEach(this::finished);
            } catch (Throwable t) {
                EngineSupport.rethrowFatal(t);
                log.debug("Could not look for finished workflow runs", t);
            }
        }
    }
}
