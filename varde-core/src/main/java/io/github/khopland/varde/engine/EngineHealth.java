package io.github.khopland.varde.engine;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeHealth.Status;
import io.github.khopland.varde.VardeHealth.TopicIssue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalInt;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/** Checks this node, the settings of its topics, and what waits in the queue. */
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
            TopicIssue tooMany = totalQueueSize(engine.admin().withQueryTimeout(QUERY_TIMEOUT));
            if (tooMany != null) {
                issues.add(tooMany);
            }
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
        return VardeHealth.builder(status)
            .nodeId(engine.lease.id)
            .producerOnly(producerOnly)
            .running(engine.isRunning())
            .fenced(engine.lease.isFenced())
            .lastHeartbeatOk(engine.lease.healthy)
            .lastHeartbeatAt(producerOnly ? null : engine.lease.lastHeartbeatAt)
            .topicConfigDrifts(drifts)
            .extensionDiagnostics(engine.lifecycle.diagnostics())
            .topicIssues(issues)
            .diagnostics(diagnostics)
            .build();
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

    /** The issue when there are more tasks than {@code maxTotalQueueSize}, or {@code null}. */
    @Nullable TopicIssue totalQueueSize(VardeAdmin admin) {
        Long max = engine.config.maxTotalQueueSize();
        if (max == null) {
            return null;
        }
        List<TopicQueueSnapshot> queues = admin.cluster().queueSnapshots();
        long total = queues.stream().mapToLong(EngineHealth::size).sum();
        return total <= max ? null : new TopicIssue(TopicIssue.ALL_TOPICS, IssueKind.TOTAL_QUEUE_SIZE,
            String.format(Locale.ROOT, "total queue size %d across %d topic(s) exceeds max %d", total, queues.size(), max));
    }

    private static long size(TopicQueueSnapshot queue) {
        return queue.ready() + queue.active() + queue.scheduled() + queue.suspended();
    }
}
