package io.github.khopland.varde.engine;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeHealth.Status;
import io.github.khopland.varde.VardeHealth.TopicIssue;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/** Checks this node, and its topics against their {@link TopicHealthPolicy}. */
final class EngineHealth {

    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(2);

    private final VardeEngine engine;

    EngineHealth(VardeEngine engine) {
        this.engine = engine;
    }

    VardeHealth health() {
        if (!engine.isHealthy()) {
            return result(Status.DOWN, List.of(), List.of(), List.of());
        }
        try {
            if (!engine.tx.slots.tryAcquire(2, TimeUnit.SECONDS)) {
                return result(Status.DEGRADED, List.of("dbInFlight saturated"), List.of(), List.of());
            }
            engine.tx.slots.release();
            Map<String, TopicOptions> declared = declared();
            List<TopicIssue> issues = new ArrayList<>();
            List<Diagnostic> diagnostics = new ArrayList<>();
            OptionalInt poolSize = PoolInfo.maximumSize(engine.config.dataSource());
            if (poolSize.isPresent() && engine.config.databaseSlots() > poolSize.getAsInt()) {
                diagnostics.add(EngineDiagnostics.poolSmallerThanDbSlots(engine.config.databaseSlots(), poolSize.getAsInt()));
            }
            List<String> drifts = engine.tx.auto(conn -> {
                try (Db.Results results = engine.db.run(conn, List.of(
                        engine.topicStore.find(declared.keySet()), engine.unhandled.find()))) {
                    List<TopicStore.Stored> stored = results.list(TopicStore.Stored::read);
                    results.list(UnhandledTopics.Unhandled::read).stream().filter(UnhandledTopics.Unhandled::isProblem)
                        .forEach(t -> {
                            issues.add(new TopicIssue(t.topic(), IssueKind.NO_HANDLER, t.describe()));
                            diagnostics.add(EngineDiagnostics.noHandler(t.topic(), t.describe(),
                                engine.lifecycle.workerTopics.keySet(), null));
                        });
                    Map<String, List<Diagnostic.Comparison>> byTopic = TopicStore.driftComparisons(declared, stored);
                    byTopic.forEach((topic, comparisons) ->
                        diagnostics.add(EngineDiagnostics.topicSettingsDriftRuntime(topic, comparisons)));
                    return byTopic.entrySet().stream()
                        .flatMap(topic -> topic.getValue().stream()
                            .map(c -> topic.getKey() + ": " + TopicStore.formatComparison(c)))
                        .toList();
                }
            });
            addPolicyIssues(engine.admin().withQueryTimeout(QUERY_TIMEOUT), issues);
            boolean producerOnly = !engine.config.processingEnabled();
            boolean degraded = !drifts.isEmpty() || issues.stream().anyMatch(i -> !producerOnly || i.kind() != IssueKind.NO_HANDLER);
            return result(degraded ? Status.DEGRADED : Status.UP, drifts, issues, diagnostics);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return result(Status.DOWN, List.of(), List.of(), List.of());
        } catch (RuntimeException e) {
            VardeEngine.log.debug("Varde health probe failed for node {}: {}", engine.lease.id, e.getMessage(), e);
            return result(Status.DOWN, List.of(), List.of(), List.of());
        }
    }

    private VardeHealth result(Status status, List<String> drifts, List<TopicIssue> issues, List<Diagnostic> diagnostics) {
        boolean producerOnly = !engine.config.processingEnabled();
        return new VardeHealth(status, engine.lease.id, producerOnly, engine.isRunning(), engine.lease.isFenced(), engine.lease.healthy,
            producerOnly ? null : engine.lease.lastHeartbeatAt, drifts, engine.lifecycle.diagnostics(), issues, diagnostics);
    }

    /** The topics whose options this node declares. */
    Map<String, TopicOptions> declared() {
        Map<String, TopicOptions> declared = new TreeMap<>();
        engine.topics.forEach((name, topic) -> {
            if (topic.options() != null) {
                declared.put(name, topic.options());
            }
        });
        return declared;
    }

    void addPolicyIssues(VardeAdmin admin, List<TopicIssue> issues) {
        Map<String, TopicHealthPolicy> policies = new TreeMap<>();
        engine.topics.forEach((name, topic) -> {
            TopicOptions options = topic.options();
            if (options != null && options.healthPolicy() != null) {
                policies.put(name, options.healthPolicy());
            }
        });
        Long maxTotal = engine.config.maxTotalQueueSize();
        if (policies.isEmpty() && maxTotal == null) {
            return;
        }
        Map<String, VardeAdmin.TopicQueueSnapshot> snapshots = new TreeMap<>();
        admin.cluster().queueSnapshots().forEach(s -> snapshots.put(s.topic(), s));
        policies.forEach((topic, policy) -> {
            VardeAdmin.TopicQueueSnapshot queue = snapshots.get(topic);
            if (queue != null) {
                check(topic, policy, queue, admin, issues);
            }
        });
        long total = snapshots.values().stream().mapToLong(EngineHealth::size).sum();
        if (maxTotal != null && total > maxTotal) {
            issues.add(issue(TopicIssue.ALL_TOPICS, IssueKind.TOTAL_QUEUE_SIZE,
                "total queue size %d across %d topic(s) exceeds max %d", total, snapshots.size(), maxTotal));
        }
    }

    private void check(
        String topic, TopicHealthPolicy policy, VardeAdmin.TopicQueueSnapshot queue, VardeAdmin admin, List<TopicIssue> issues
    ) {
        Long maxSize = policy.maxQueueSize();
        if (maxSize != null && size(queue) > maxSize) {
            issues.add(issue(topic, IssueKind.QUEUE_SIZE,
                "queue size %d exceeds max %d (ready=%d, active=%d, scheduled=%d, suspended=%d)", size(queue), maxSize,
                queue.ready(), queue.active(), queue.scheduled(), queue.suspended()));
        }
        Instant oldest = queue.oldestReadyAt();
        Duration maxIdle = policy.maxIdleTime();
        if (maxIdle != null && oldest != null && Duration.between(oldest, queue.takenAt()).compareTo(maxIdle) > 0) {
            issues.add(issue(topic, IssueKind.IDLE_TIME, "oldest ready task waiting %s (max %s, %d ready)",
                format(Duration.between(oldest, queue.takenAt())), format(maxIdle), queue.ready()));
        }
        Double maxRate = policy.maxFailureRate();
        if (maxRate != null) {
            VardeAdmin.OutcomeCounts outcomes =
                admin.topic(topic).outcomeCounts(queue.takenAt().minus(policy.failureWindow()), queue.takenAt());
            TopicHealthWindow.Counts local = engine.onWorker(topic,
                worker -> worker.health != null ? worker.health.snapshot(engine.now()) : TopicHealthWindow.Counts.ZERO);
            long succeeded = Math.max(outcomes.count(VardeAdmin.Outcome.SUCCEEDED), local != null ? local.succeeded() : 0L);
            long failed = Math.max(queue.failing(), local != null ? local.failed() : 0L);
            double rate = (double) failed / Math.max(1L, succeeded + failed);
            if (succeeded + failed >= policy.minSamples() && rate > maxRate) {
                issues.add(issue(topic, IssueKind.FAILURE_RATE, "failure rate %.1f%% (%d/%d) exceeds max %.1f%%",
                    rate * 100.0, failed, succeeded + failed, maxRate * 100.0));
            }
        }
    }

    @SuppressWarnings("AnnotateFormatMethod")
    private static TopicIssue issue(String topic, IssueKind kind, String format, Object... args) {
        return new TopicIssue(topic, kind, String.format(Locale.ROOT, format, args));
    }

    private static long size(VardeAdmin.TopicQueueSnapshot queue) {
        return queue.ready() + queue.active() + queue.scheduled() + queue.suspended();
    }

    private static String format(Duration d) {
        long seconds = d.toSeconds();
        return seconds < 60 ? seconds + "s"
            : seconds % 3600 == 0 ? seconds / 3600 + "h"
            : seconds % 60 == 0 ? seconds / 60 + "m"
            : seconds / 60 + "m" + seconds % 60 + "s";
    }
}
