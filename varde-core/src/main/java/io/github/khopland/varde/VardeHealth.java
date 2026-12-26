package io.github.khopland.varde;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Snapshot of node health, rolling-deploy topic configuration parity, per-topic SLA health issues,
 * and optional informational diagnostics reported by {@link io.github.khopland.varde.extension.TopicExtension}s.
 *
 * @param nodeId       this node's id in {@code varde.node}, or 0 on a producer-only node, which has none
 * @param producerOnly whether this node only pushes tasks ({@link Varde.Builder#producerOnly()}). Such a node has no
 *                     heartbeat, and lists {@link IssueKind#NO_HANDLER} issues without being {@link Status#DEGRADED} by
 *                     them: they are for the nodes that run tasks, and a producer that stopped taking requests would
 *                     not help
 */
public record VardeHealth(
    Status status,
    long nodeId,
    boolean producerOnly,
    boolean running,
    boolean fenced,
    boolean lastHeartbeatOk,
    @Nullable Instant lastHeartbeatAt,
    List<String> topicConfigDrifts,
    Map<String, Map<String, String>> extensionDiagnostics,
    List<TopicIssue> topicIssues,
    List<Diagnostic> diagnostics
) {

    public VardeHealth {
        topicConfigDrifts = List.copyOf(topicConfigDrifts);
        extensionDiagnostics = copyDiagnostics(extensionDiagnostics);
        topicIssues = List.copyOf(topicIssues);
        diagnostics = List.copyOf(diagnostics);
    }

    public VardeHealth(
        Status status,
        long nodeId,
        boolean producerOnly,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        @Nullable Instant lastHeartbeatAt,
        List<String> topicConfigDrifts,
        Map<String, Map<String, String>> extensionDiagnostics,
        List<TopicIssue> topicIssues
    ) {
        this(status, nodeId, producerOnly, running, fenced, lastHeartbeatOk, lastHeartbeatAt,
            topicConfigDrifts, extensionDiagnostics, topicIssues, List.of());
    }

    private static Map<String, Map<String, String>> copyDiagnostics(Map<String, Map<String, String>> input) {
        if (input.isEmpty()) {
            return Map.of();
        }
        Map<String, Map<String, String>> outer = new LinkedHashMap<>(input.size());
        for (Map.Entry<String, Map<String, String>> entry : input.entrySet()) {
            outer.put(entry.getKey(), Collections.unmodifiableMap(new LinkedHashMap<>(entry.getValue())));
        }
        return Collections.unmodifiableMap(outer);
    }

    public enum Status {
        UP,
        DEGRADED,
        DOWN
    }

    /**
     * What is wrong with a topic: a limit of its {@link TopicHealthPolicy} or of {@link Varde.Builder#maxTotalQueueSize}, or
     * tasks that have waited for a minute while no running node handles the topic.
     */
    public enum IssueKind {
        FAILURE_RATE,
        IDLE_TIME,
        QUEUE_SIZE,
        TOTAL_QUEUE_SIZE,
        NO_HANDLER
    }

    /** Something wrong with a topic, or with all of them ({@link #ALL_TOPICS}), reported in {@link #topicIssues()}. */
    public record TopicIssue(String topic, IssueKind kind, String detail) {

        /** Topic sentinel used for global queue-wide issues such as {@link IssueKind#TOTAL_QUEUE_SIZE}. */
        public static final String ALL_TOPICS = "*";

        public TopicIssue {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(detail, "detail");
        }
    }
}
