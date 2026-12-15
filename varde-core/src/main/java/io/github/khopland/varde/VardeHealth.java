package io.github.khopland.varde;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * Snapshot of node health, partition readiness, rolling-deploy topic configuration parity,
 * and optional informational diagnostics reported by {@link io.github.khopland.varde.extension.TopicExtension}s.
 */
public record VardeHealth(
    Status status,
    long nodeId,
    boolean running,
    boolean fenced,
    boolean lastHeartbeatOk,
    @Nullable Instant lastHeartbeatAt,
    List<String> missingPartitions,
    List<String> topicConfigDrifts,
    Map<String, Map<String, String>> extensionDiagnostics,
    Map<String, TopicHealth> topicHealth
) {

    public VardeHealth {
        missingPartitions = List.copyOf(missingPartitions);
        topicConfigDrifts = List.copyOf(topicConfigDrifts);
        extensionDiagnostics = copyDiagnostics(extensionDiagnostics);
        topicHealth = topicHealth.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(topicHealth));
    }

    public VardeHealth(
        Status status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        @Nullable Instant lastHeartbeatAt,
        List<String> missingPartitions,
        List<String> topicConfigDrifts,
        Map<String, Map<String, String>> extensionDiagnostics
    ) {
        this(status, nodeId, running, fenced, lastHeartbeatOk, lastHeartbeatAt,
            missingPartitions, topicConfigDrifts, extensionDiagnostics, Map.of());
    }

    public VardeHealth(
        Status status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        @Nullable Instant lastHeartbeatAt,
        List<String> missingPartitions,
        List<String> topicConfigDrifts
    ) {
        this(status, nodeId, running, fenced, lastHeartbeatOk, lastHeartbeatAt,
            missingPartitions, topicConfigDrifts, Map.of(), Map.of());
    }

    /** Health evaluation for a topic that defines {@link TopicHealthThresholds}. */
    public record TopicHealth(Status status, List<String> violations) {
        public TopicHealth {
            violations = List.copyOf(violations);
        }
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
}
