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
 */
public record VardeHealth(
    Status status,
    long nodeId,
    boolean running,
    boolean fenced,
    boolean lastHeartbeatOk,
    @Nullable Instant lastHeartbeatAt,
    List<String> topicConfigDrifts,
    Map<String, Map<String, String>> extensionDiagnostics,
    List<TopicIssue> topicIssues
) {

    public VardeHealth {
        topicConfigDrifts = List.copyOf(topicConfigDrifts);
        extensionDiagnostics = copyDiagnostics(extensionDiagnostics);
        topicIssues = List.copyOf(topicIssues);
    }

    public VardeHealth(
        Status status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        @Nullable Instant lastHeartbeatAt,
        List<String> topicConfigDrifts,
        Map<String, Map<String, String>> extensionDiagnostics
    ) {
        this(status, nodeId, running, fenced, lastHeartbeatOk, lastHeartbeatAt,
            topicConfigDrifts, extensionDiagnostics, List.of());
    }

    public VardeHealth(
        Status status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        @Nullable Instant lastHeartbeatAt,
        List<String> topicConfigDrifts
    ) {
        this(status, nodeId, running, fenced, lastHeartbeatOk, lastHeartbeatAt,
            topicConfigDrifts, Map.of(), List.of());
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

    /** Kind of SLA health breach configured via {@link TopicHealthPolicy} or {@link Varde.Builder#maxTotalQueueSize}. */
    public enum IssueKind {
        FAILURE_RATE,
        IDLE_TIME,
        QUEUE_SIZE,
        TOTAL_QUEUE_SIZE
    }

    /** Per-topic (or global, with {@link #ALL_TOPICS}) SLA threshold breach reported in {@link #topicIssues()}. */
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
