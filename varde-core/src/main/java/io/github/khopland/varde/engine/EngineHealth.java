package io.github.khopland.varde.engine;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.extension.TopicExtension;

/** Builds the engine's health report: fencing, worker liveness, partition readiness, config drift, and extension diagnostics. */
final class EngineHealth {

    private final VardeEngine engine;

    EngineHealth(VardeEngine engine) {
        this.engine = engine;
    }

    /** H8: Checks both DB-reported fencing and local lease deadline watchdog. */
    boolean isFenced() {
        if (engine.fenced.get()) {
            return true;
        }
        if (!engine.started.get() || engine.closed.get()) {
            return false;
        }
        long lastOk = engine.lastHeartbeatSuccessNanos.get();
        if (lastOk == 0L) {
            return false;
        }
        long marginNanos = Math.max(engine.heartbeatInterval.toNanos(), engine.nodeLease.toNanos() / 4);
        long maxSilentNanos = Math.max(engine.heartbeatInterval.toNanos(), engine.nodeLease.toNanos() - marginNanos);
        if (System.nanoTime() - lastOk > maxSilentNanos) {
            if (engine.fenced.compareAndSet(false, true)) {
                engine.lastHeartbeatOk.set(false);
                VardeEngine.log.error("Varde node {} locally self-fenced: heartbeat silent longer than lease safety margin", engine.nodeId.get());
                engine.wakeAllTopicsForGate();
            }
            return true;
        }
        return false;
    }

    VardeHealth health() {
        boolean running = engine.isRunning();
        boolean isFencedNow = isFenced();
        boolean hbOk = engine.lastHeartbeatOk.get();
        Instant hbAt = engine.lastHeartbeatAt.get();
        long id = engine.nodeId.get();
        Map<String, Map<String, String>> extDiag = collectExtensionDiagnostics();
        if (!running || isFencedNow || !hbOk) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), List.of(), extDiag);
        }
        // M11: Bounded tryAcquire so health probes never block indefinitely under worker saturation
        boolean acquired = false;
        try {
            acquired = engine.dbInFlight.tryAcquire(2, TimeUnit.SECONDS);
            if (!acquired) {
                return new VardeHealth(VardeHealth.Status.DEGRADED, id, true, false, hbOk, hbAt,
                    List.of(), List.of("dbInFlight saturated"), extDiag);
            }
            return engine.tx.inTransactionDirect(engine.dataSource, conn -> {
                List<String> missing = engine.protocol.findMissingUpcomingPartitions(conn, 2);
                List<String> drifts = engine.protocol.findTopicConfigDrifts(conn, List.copyOf(engine.registrations.values()));
                VardeHealth.Status status = (missing.isEmpty() && drifts.isEmpty())
                    ? VardeHealth.Status.UP
                    : VardeHealth.Status.DEGRADED;
                return new VardeHealth(status, id, true, false, true, hbAt, missing, drifts, extDiag);
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), List.of(), extDiag);
        } catch (RuntimeException e) {
            VardeEngine.log.debug("Varde health probe failed for node {}: {}", id, e.getMessage(), e);
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), List.of(), extDiag);
        } finally {
            if (acquired) {
                engine.dbInFlight.release();
            }
        }
    }

    Map<String, Map<String, String>> collectExtensionDiagnostics() {
        if (engine.startedExtensions.isEmpty()) {
            return Map.of();
        }
        Map<String, Map<String, String>> result = null;
        for (TopicExtension ext : engine.startedExtensions) {
            try {
                Map<String, String> diag = ext.diagnostics();
                if (diag != null && !diag.isEmpty()) {
                    if (result == null) {
                        result = new LinkedHashMap<>();
                    }
                    Map<String, String> existing = result.get(ext.name());
                    if (existing == null) {
                        result.put(ext.name(), new LinkedHashMap<>(diag));
                    } else {
                        existing.putAll(diag);
                    }
                }
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                VardeEngine.log.debug("Extension '{}' diagnostics() failed: {}", ext.name(), t.getMessage());
            }
        }
        return result != null ? result : Map.of();
    }
}
