package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;

/** Builds the engine's health report: fencing, worker liveness, config drift, per-topic SLAs, and extension diagnostics. */
final class EngineHealth {

    private static final Duration SLA_QUERY_TIMEOUT = Duration.ofSeconds(2);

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
        if (System.nanoTime() - lastOk > maxSilentNanos(engine.heartbeatInterval, engine.nodeLease)) {
            if (engine.fenced.compareAndSet(false, true)) {
                engine.lastHeartbeatOk.set(false);
                VardeEngine.log.error("Varde node {} locally self-fenced: heartbeat silent longer than lease safety margin", engine.nodeId.get());
                engine.wakeAllTopicsForGate();
            }
            return true;
        }
        return false;
    }

    /**
     * How long the heartbeat may stay silent before this node fences itself: the lease minus a safety margin
     * of one heartbeat interval or a quarter of the lease, whichever is longer.
     *
     * <p>The margin never takes more than half of what the lease has beyond one interval. At the shortest
     * allowed lease (two intervals) the silence limit is therefore one and a half intervals: late enough that
     * an ordinary tick, delayed by jitter and its own round trip, is never mistaken for a lost lease, and still
     * half an interval before the lease runs out in Postgres.
     */
    static long maxSilentNanos(Duration heartbeatInterval, Duration nodeLease) {
        long interval = heartbeatInterval.toNanos();
        long lease = nodeLease.toNanos();
        long margin = Math.min(Math.max(interval, lease / 4), Math.max(0L, (lease - interval) / 2));
        return lease - margin;
    }

    VardeHealth health() {
        boolean running = engine.isRunning();
        boolean isFencedNow = isFenced();
        boolean hbOk = engine.lastHeartbeatOk.get();
        Instant hbAt = engine.lastHeartbeatAt.get();
        long id = engine.nodeId.get();
        Map<String, Map<String, String>> extDiag = collectExtensionDiagnostics();
        if (!running || isFencedNow || !hbOk) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), extDiag, List.of());
        }
        // M11: Bounded tryAcquire so health probes never block indefinitely under worker saturation
        boolean acquired = false;
        try {
            acquired = engine.dbInFlight.tryAcquire(2, TimeUnit.SECONDS);
            if (!acquired) {
                return new VardeHealth(VardeHealth.Status.DEGRADED, id, true, false, hbOk, hbAt,
                    List.of("dbInFlight saturated"), extDiag, List.of());
            }
            List<InternalTopic<?>> regs = List.copyOf(engine.registrations.values());
            List<SlaTarget> slaTopics = selectSlaTopics(regs);
            boolean evaluateHealth = !slaTopics.isEmpty() || engine.maxTotalQueueSize != null;
            // One read-only statement when no health thresholds are configured: no BEGIN/COMMIT round trips
            return engine.tx.inAutoCommitDirect(engine.dataSource, conn -> {
                List<String> drifts = engine.protocol.findTopicConfigDrifts(conn, regs);
                List<VardeHealth.TopicIssue> topicIssues = evaluateHealth
                    ? evaluateTopicHealth(conn, slaTopics)
                    : List.of();
                VardeHealth.Status status = drifts.isEmpty() && topicIssues.isEmpty()
                    ? VardeHealth.Status.UP
                    : VardeHealth.Status.DEGRADED;
                return new VardeHealth(status, id, true, false, true, hbAt, drifts, extDiag, topicIssues);
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), extDiag, List.of());
        } catch (RuntimeException e) {
            VardeEngine.log.debug("Varde health probe failed for node {}: {}", id, e.getMessage(), e);
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), extDiag, List.of());
        } finally {
            if (acquired) {
                engine.dbInFlight.release();
            }
        }
    }

    private record SlaTarget(String topic, TopicHealthPolicy policy) {}

    private static List<SlaTarget> selectSlaTopics(List<InternalTopic<?>> regs) {
        List<SlaTarget> result = null;
        for (InternalTopic<?> reg : regs) {
            var options = reg.options();
            if (options != null && options.healthPolicy() != null) {
                if (result == null) {
                    result = new ArrayList<>();
                }
                result.add(new SlaTarget(reg.name(), options.healthPolicy()));
            }
        }
        if (result == null) {
            return List.of();
        }
        result.sort(Comparator.comparing(SlaTarget::topic));
        return result;
    }

    private List<VardeHealth.TopicIssue> evaluateTopicHealth(Connection conn, List<SlaTarget> slaTopics)
        throws SQLException {
        Connection timedConn = QueryTimeouts.wrap(conn, SLA_QUERY_TIMEOUT);
        List<VardeAdmin.TopicQueueSnapshot> snapshotList = engine.protocol.adminQueries().queueSnapshots(timedConn);
        Map<String, VardeAdmin.TopicQueueSnapshot> snapshots = new HashMap<>(snapshotList.size() * 2);
        Instant dbNow = null;
        for (VardeAdmin.TopicQueueSnapshot s : snapshotList) {
            snapshots.put(s.topic(), s);
            if (dbNow == null) {
                dbNow = s.takenAt();
            }
        }
        Instant now = dbNow != null ? dbNow : engine.engineNow();
        Instant localNow = engine.engineNow();

        Map<Duration, Map<String, VardeAdmin.OutcomeCounts>> outcomesByWindow = new HashMap<>();
        for (SlaTarget target : slaTopics) {
            TopicHealthPolicy policy = target.policy();
            if (policy.maxFailureRate() != null && !outcomesByWindow.containsKey(policy.failureWindow())) {
                List<VardeAdmin.OutcomeCounts> rows = engine.protocol.adminQueries().outcomeCounts(
                    timedConn, null, now.minus(policy.failureWindow()), now);
                Map<String, VardeAdmin.OutcomeCounts> byTopic = new HashMap<>(rows.size() * 2);
                for (VardeAdmin.OutcomeCounts c : rows) {
                    byTopic.put(c.topic(), c);
                }
                outcomesByWindow.put(policy.failureWindow(), byTopic);
            }
        }

        List<VardeHealth.TopicIssue> issues = new ArrayList<>();
        for (SlaTarget target : slaTopics) {
            String topic = target.topic();
            TopicHealthPolicy policy = target.policy();
            VardeAdmin.TopicQueueSnapshot snap = snapshots.get(topic);
            Long maxQueueSize = policy.maxQueueSize();
            if (maxQueueSize != null && snap != null) {
                long depth = queueDepth(snap);
                if (depth > maxQueueSize) {
                    issues.add(new VardeHealth.TopicIssue(
                        topic,
                        VardeHealth.IssueKind.QUEUE_SIZE,
                        String.format(Locale.ROOT,
                            "queue size %d exceeds max %d (ready=%d, active=%d, scheduled=%d, suspended=%d)",
                            depth, maxQueueSize, snap.ready(), snap.active(), snap.scheduled(), snap.suspended())
                    ));
                }
            }
            Duration maxIdle = policy.maxIdleTime();
            if (maxIdle != null && snap != null && snap.ready() > 0 && snap.oldestReadyAt() != null) {
                Duration idle = Duration.between(snap.oldestReadyAt(), snap.takenAt());
                if (idle.compareTo(maxIdle) > 0) {
                    issues.add(new VardeHealth.TopicIssue(
                        topic,
                        VardeHealth.IssueKind.IDLE_TIME,
                        String.format(Locale.ROOT, "oldest ready task waiting %s (max %s, %d ready)",
                            formatDuration(idle), formatDuration(maxIdle), snap.ready())
                    ));
                }
            }
            Double maxFailureRate = policy.maxFailureRate();
            if (maxFailureRate != null) {
                Map<String, VardeAdmin.OutcomeCounts> windowCounts = outcomesByWindow.get(policy.failureWindow());
                VardeAdmin.OutcomeCounts dbOutcomes = windowCounts != null ? windowCounts.get(topic) : null;
                long dbSucceeded = dbOutcomes != null ? dbOutcomes.count(VardeAdmin.Outcome.SUCCEEDED) : 0L;
                long dbFailing = snap != null ? snap.failing() : 0L;
                TopicHealthWindow.Counts local = localHealthCounts(topic, localNow);
                long succeeded = Math.max(dbSucceeded, local.succeeded());
                long failed = Math.max(dbFailing, local.failed());
                long total = succeeded + failed;
                if (total >= policy.minSamples()) {
                    double rate = (double) failed / (double) total;
                    if (rate > maxFailureRate) {
                        issues.add(new VardeHealth.TopicIssue(
                            topic,
                            VardeHealth.IssueKind.FAILURE_RATE,
                            String.format(Locale.ROOT, "failure rate %.1f%% (%d/%d) exceeds max %.1f%%",
                                rate * 100.0, failed, total, maxFailureRate * 100.0)
                        ));
                    }
                }
            }
        }
        Long maxTotalQueueSize = engine.maxTotalQueueSize;
        if (maxTotalQueueSize != null) {
            long totalDepth = 0L;
            for (VardeAdmin.TopicQueueSnapshot snap : snapshotList) {
                totalDepth += queueDepth(snap);
            }
            if (totalDepth > maxTotalQueueSize) {
                issues.add(new VardeHealth.TopicIssue(
                    VardeHealth.TopicIssue.ALL_TOPICS,
                    VardeHealth.IssueKind.TOTAL_QUEUE_SIZE,
                    String.format(Locale.ROOT, "total queue size %d across %d topic(s) exceeds max %d",
                        totalDepth, snapshotList.size(), maxTotalQueueSize)
                ));
            }
        }
        return issues;
    }

    private static long queueDepth(VardeAdmin.TopicQueueSnapshot snap) {
        return snap.ready() + snap.active() + snap.scheduled() + snap.suspended();
    }

    private TopicHealthWindow.Counts localHealthCounts(String topic, Instant now) {
        Integer topicId = engine.topicIds.get(topic);
        if (topicId == null) {
            return TopicHealthWindow.Counts.ZERO;
        }
        TopicWorker<?> worker = engine.workersByTopicId.get(topicId);
        if (worker == null || worker.healthWindow == null) {
            return TopicHealthWindow.Counts.ZERO;
        }
        return worker.healthWindow.snapshot(now);
    }

    private static String formatDuration(Duration d) {
        long seconds = d.toSeconds();
        if (seconds < 60) {
            return seconds + "s";
        }
        if (seconds % 3600 == 0) {
            return (seconds / 3600) + "h";
        }
        if (seconds % 60 == 0) {
            return (seconds / 60) + "m";
        }
        return (seconds / 60) + "m" + (seconds % 60) + "s";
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
