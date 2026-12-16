package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.TopicHealthThresholds;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/** Builds the engine's health report: fencing, worker liveness, per-topic thresholds, and extension diagnostics. */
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
                Map<String, VardeHealth.TopicHealth> topicHealth = evaluateTopicThresholds(conn);
                boolean anyTopicDegraded = topicHealth.values().stream()
                    .anyMatch(th -> th.status() != VardeHealth.Status.UP);
                VardeHealth.Status status = (missing.isEmpty() && drifts.isEmpty() && !anyTopicDegraded)
                    ? VardeHealth.Status.UP
                    : VardeHealth.Status.DEGRADED;
                return new VardeHealth(status, id, true, false, true, hbAt, missing, drifts, extDiag, topicHealth);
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

    private Map<String, VardeHealth.TopicHealth> evaluateTopicThresholds(Connection conn) throws SQLException {
        List<Varde.TopicRegistration<?>> configured = new ArrayList<>();
        for (Varde.TopicRegistration<?> reg : engine.registrations.values()) {
            io.github.khopland.varde.TopicOptions opts = reg.options();
            if (opts != null && opts.healthThresholds().isConfigured()) {
                configured.add(reg);
            }
        }
        if (configured.isEmpty()) {
            return Map.of();
        }
        Instant now = Instant.now().plus(engine.currentClockOffset());
        Map<String, VardeAdmin.TopicQueueSnapshot> snapshots = new HashMap<>();
        for (VardeAdmin.TopicQueueSnapshot snap : engine.protocol.queueSnapshots(conn)) {
            snapshots.put(snap.topic(), snap);
        }

        Map<String, VardeHealth.TopicHealth> out = new LinkedHashMap<>();
        for (Varde.TopicRegistration<?> reg : configured) {
            io.github.khopland.varde.TopicOptions opts = reg.options();
            if (opts == null) {
                continue;
            }
            String topic = reg.ref().name();
            TopicHealthThresholds t = opts.healthThresholds();
            List<String> violations = new ArrayList<>();
            VardeAdmin.TopicQueueSnapshot snap = snapshots.get(topic);

            if (t.maxReadyAge() != null && snap != null && snap.ready() > 0 && snap.oldestReadyAt() != null) {
                Duration age = Duration.between(snap.oldestReadyAt(), snap.takenAt());
                if (age.compareTo(t.maxReadyAge()) > 0) {
                    violations.add(String.format(Locale.ROOT,
                        "ready lag %s exceeds max %s", age, t.maxReadyAge()));
                }
            }

            if (t.maxBacklog() != null && snap != null) {
                long backlog = snap.ready() + snap.active() + snap.scheduled();
                if (backlog > t.maxBacklog()) {
                    violations.add(String.format(Locale.ROOT,
                        "backlog %d exceeds max %d", backlog, t.maxBacklog()));
                }
            }

            Short topicId = engine.topicIds.get(topic);
            if (topicId == null) {
                topicId = engine.protocol.findTopicId(conn, topic);
            }

            if (topicId != null && t.maxFailureRate() != null) {
                Instant since = now.minus(t.failureWindow());
                long succeeded = countSucceededSince(conn, topicId, since);
                long failed = countFailedAttemptsSince(conn, topicId, since);
                long total = succeeded + failed;
                if (total >= t.minSampleSize()) {
                    double rate = (double) failed / (double) total;
                    if (rate > t.maxFailureRate()) {
                        violations.add(String.format(Locale.ROOT,
                            "failure rate %.1f%% exceeds max %.1f%% (%d/%d in %s)",
                            rate * 100.0, t.maxFailureRate() * 100.0, failed, total, t.failureWindow()));
                    }
                }
            }

            if (topicId != null && t.maxIdleTime() != null) {
                @Nullable Instant lastCompleted = lastCompletedAt(conn, topicId);
                if (lastCompleted != null) {
                    Duration idle = Duration.between(lastCompleted, now);
                    if (idle.compareTo(t.maxIdleTime()) > 0) {
                        violations.add(String.format(Locale.ROOT,
                            "idle %s since last completion exceeds max %s", idle, t.maxIdleTime()));
                    }
                }
            }

            VardeHealth.Status topicStatus = violations.isEmpty()
                ? VardeHealth.Status.UP
                : VardeHealth.Status.DEGRADED;
            out.put(topic, new VardeHealth.TopicHealth(topicStatus, violations));
        }
        return out;
    }

    private static long countSucceededSince(Connection conn, short topicId, Instant since) throws SQLException {
        String sql = "SELECT count(*) FROM varde.task_outcome WHERE topic_id = ? AND outcome = 1 AND completed_at >= ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setTimestamp(2, Timestamp.from(since));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static long countFailedAttemptsSince(Connection conn, short topicId, Instant since) throws SQLException {
        String sql = "SELECT count(*) FROM varde.task_attempt_error WHERE topic_id = ? AND failed_at >= ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            ps.setTimestamp(2, Timestamp.from(since));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private static @Nullable Instant lastCompletedAt(Connection conn, short topicId) throws SQLException {
        String sql = "SELECT max(completed_at) FROM varde.task_outcome WHERE topic_id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                Timestamp ts = rs.getTimestamp(1);
                return ts != null ? ts.toInstant() : null;
            }
        }
    }
}
