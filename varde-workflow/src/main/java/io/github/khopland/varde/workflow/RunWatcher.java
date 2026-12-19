package io.github.khopland.varde.workflow;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wakes {@link RunHandle#await} callers when a run finishes, through {@code LISTEN <schema>_workflow_done} (the
 * channel {@link WorkflowStore#finish} notifies in the finishing transaction).
 *
 * <p>Started by the first await on this node, so nodes that never await hold no {@code LISTEN} connection. One
 * virtual thread holds one pooled connection; it reconnects after errors, and wakes every waiter after a reconnect
 * since notifications sent while it was down are lost. Waiters also re-read the run every second, so a missed
 * notification only delays them.
 */
final class RunWatcher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RunWatcher.class);
    private static final int POLL_MS = 500;
    private static final Duration RECONNECT_DELAY = Duration.ofSeconds(1);

    private final DataSource dataSource;
    private final String channel;
    private final Map<UUID, List<CompletableFuture<Void>>> waiters = new ConcurrentHashMap<>();

    private volatile boolean closed;
    private @Nullable Thread thread;

    RunWatcher(DataSource dataSource, String channel) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.channel = Objects.requireNonNull(channel, "channel");
    }

    /** A future completed when {@code runId} may have finished; {@link #unregister} it when done waiting. */
    CompletableFuture<Void> register(UUID runId) {
        ensureStarted();
        CompletableFuture<Void> future = new CompletableFuture<>();
        // adds inside the map's lock: unregister drops a list it emptied, which must not be the one added to here
        waiters.compute(runId, (_, existing) -> {
            List<CompletableFuture<Void>> list = existing != null ? existing : new CopyOnWriteArrayList<>();
            list.add(future);
            return list;
        });
        return future;
    }

    @SuppressWarnings("ReferenceEquality") // each waiter is its own future
    void unregister(UUID runId, CompletableFuture<Void> future) {
        waiters.computeIfPresent(runId, (_, list) -> {
            list.removeIf(f -> f == future);
            return list.isEmpty() ? null : list;
        });
    }

    private synchronized void ensureStarted() {
        if (thread == null && !closed) {
            thread = Thread.ofVirtual().name("varde-workflow-listen").start(this::listen);
        }
    }

    private void listen() {
        String quoted = "\"" + channel.replace("\"", "\"\"") + "\"";
        while (!closed) {
            try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
                conn.setAutoCommit(true);
                st.execute("LISTEN " + quoted);
                wakeAll(); // anything that finished while not listening
                PGConnection pg = conn.unwrap(PGConnection.class);
                while (!closed) {
                    PGNotification[] notes = pg.getNotifications(POLL_MS);
                    if (notes == null) {
                        continue;
                    }
                    for (PGNotification note : notes) {
                        wake(note.getParameter());
                    }
                }
            } catch (SQLException | RuntimeException e) {
                if (closed) {
                    break;
                }
                log.debug("Workflow LISTEN connection lost, reconnecting: {}", e.toString());
                try {
                    Thread.sleep(RECONNECT_DELAY);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void wake(String runId) {
        UUID id;
        try {
            id = UUID.fromString(runId);
        } catch (IllegalArgumentException e) {
            return;
        }
        List<CompletableFuture<Void>> list = waiters.get(id);
        if (list != null) {
            list.forEach(f -> f.complete(null));
        }
    }

    private void wakeAll() {
        waiters.values().forEach(list -> list.forEach(f -> f.complete(null)));
    }

    @Override
    public void close() {
        Thread running;
        synchronized (this) {
            closed = true;
            running = thread;
        }
        if (running != null) {
            running.interrupt();
        }
        wakeAll();
    }
}
