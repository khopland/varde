package io.github.khopland.varde;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * Snapshot of node health, rolling-deploy topic configuration parity, per-topic SLA health issues,
 * and optional informational diagnostics reported by {@link io.github.khopland.varde.extension.TopicExtension}s.
 */
public final class VardeHealth {

    private final Status status;
    private final long nodeId;
    private final boolean producerOnly;
    private final boolean running;
    private final boolean fenced;
    private final boolean lastHeartbeatOk;
    private final @Nullable Instant lastHeartbeatAt;
    private final List<String> topicConfigDrifts;
    private final Map<String, Map<String, String>> extensionDiagnostics;
    private final List<TopicIssue> topicIssues;
    private final List<Diagnostic> diagnostics;

    VardeHealth(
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
        this.status = Objects.requireNonNull(status, "status");
        this.nodeId = nodeId;
        this.producerOnly = producerOnly;
        this.running = running;
        this.fenced = fenced;
        this.lastHeartbeatOk = lastHeartbeatOk;
        this.lastHeartbeatAt = lastHeartbeatAt;
        this.topicConfigDrifts = List.copyOf(topicConfigDrifts);
        this.extensionDiagnostics = copyDiagnostics(extensionDiagnostics);
        this.topicIssues = List.copyOf(topicIssues);
        this.diagnostics = List.copyOf(diagnostics);
    }

    @JsonProperty("status")
    public Status status() {
        return status;
    }

    /** This node's id in {@code varde.node}, or 0 on a producer-only node, which has none. */
    @JsonProperty("nodeId")
    public long nodeId() {
        return nodeId;
    }

    /**
     * Whether this node only pushes tasks ({@link Varde.Builder#producerOnly()}). Such a node has no
     * heartbeat, and lists {@link IssueKind#NO_HANDLER} issues without being {@link Status#DEGRADED} by
     * them: they are for the nodes that run tasks, and a producer that stopped taking requests would
     * not help.
     */
    @JsonProperty("producerOnly")
    public boolean producerOnly() {
        return producerOnly;
    }

    @JsonProperty("running")
    public boolean running() {
        return running;
    }

    @JsonProperty("fenced")
    public boolean fenced() {
        return fenced;
    }

    @JsonProperty("lastHeartbeatOk")
    public boolean lastHeartbeatOk() {
        return lastHeartbeatOk;
    }

    @JsonProperty("lastHeartbeatAt")
    public @Nullable Instant lastHeartbeatAt() {
        return lastHeartbeatAt;
    }

    @JsonProperty("topicConfigDrifts")
    public List<String> topicConfigDrifts() {
        return topicConfigDrifts;
    }

    @JsonProperty("extensionDiagnostics")
    public Map<String, Map<String, String>> extensionDiagnostics() {
        return extensionDiagnostics;
    }

    @JsonProperty("topicIssues")
    public List<TopicIssue> topicIssues() {
        return topicIssues;
    }

    @JsonProperty("diagnostics")
    public List<Diagnostic> diagnostics() {
        return diagnostics;
    }

    public static Builder builder(Status status) {
        return new Builder(status);
    }

    public Builder toBuilder() {
        return new Builder(status)
            .nodeId(nodeId)
            .producerOnly(producerOnly)
            .running(running)
            .fenced(fenced)
            .lastHeartbeatOk(lastHeartbeatOk)
            .lastHeartbeatAt(lastHeartbeatAt)
            .topicConfigDrifts(topicConfigDrifts)
            .extensionDiagnostics(extensionDiagnostics)
            .topicIssues(topicIssues)
            .diagnostics(diagnostics);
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

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof VardeHealth other
            && status == other.status
            && nodeId == other.nodeId
            && producerOnly == other.producerOnly
            && running == other.running
            && fenced == other.fenced
            && lastHeartbeatOk == other.lastHeartbeatOk
            && Objects.equals(lastHeartbeatAt, other.lastHeartbeatAt)
            && topicConfigDrifts.equals(other.topicConfigDrifts)
            && extensionDiagnostics.equals(other.extensionDiagnostics)
            && topicIssues.equals(other.topicIssues)
            && diagnostics.equals(other.diagnostics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(status, nodeId, producerOnly, running, fenced, lastHeartbeatOk,
            lastHeartbeatAt, topicConfigDrifts, extensionDiagnostics, topicIssues, diagnostics);
    }

    @Override
    public String toString() {
        return "VardeHealth["
            + "status=" + status
            + ", nodeId=" + nodeId
            + ", producerOnly=" + producerOnly
            + ", running=" + running
            + ", fenced=" + fenced
            + ", lastHeartbeatOk=" + lastHeartbeatOk
            + ", lastHeartbeatAt=" + lastHeartbeatAt
            + ", topicConfigDrifts=" + topicConfigDrifts
            + ", extensionDiagnostics=" + extensionDiagnostics
            + ", topicIssues=" + topicIssues
            + ", diagnostics=" + diagnostics
            + ']';
    }

    /** Builder for {@link VardeHealth}. */
    public static final class Builder {
        private final Status status;
        private long nodeId;
        private boolean producerOnly;
        private boolean running;
        private boolean fenced;
        private boolean lastHeartbeatOk;
        private @Nullable Instant lastHeartbeatAt;
        private List<String> topicConfigDrifts = List.of();
        private Map<String, Map<String, String>> extensionDiagnostics = Map.of();
        private List<TopicIssue> topicIssues = List.of();
        private List<Diagnostic> diagnostics = List.of();

        private Builder(Status status) {
            this.status = Objects.requireNonNull(status, "status");
        }

        public Builder nodeId(long nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        public Builder producerOnly(boolean producerOnly) {
            this.producerOnly = producerOnly;
            return this;
        }

        public Builder running(boolean running) {
            this.running = running;
            return this;
        }

        public Builder fenced(boolean fenced) {
            this.fenced = fenced;
            return this;
        }

        public Builder lastHeartbeatOk(boolean lastHeartbeatOk) {
            this.lastHeartbeatOk = lastHeartbeatOk;
            return this;
        }

        public Builder lastHeartbeatAt(@Nullable Instant lastHeartbeatAt) {
            this.lastHeartbeatAt = lastHeartbeatAt;
            return this;
        }

        public Builder topicConfigDrifts(List<String> topicConfigDrifts) {
            this.topicConfigDrifts = Objects.requireNonNull(topicConfigDrifts, "topicConfigDrifts");
            return this;
        }

        public Builder extensionDiagnostics(Map<String, Map<String, String>> extensionDiagnostics) {
            this.extensionDiagnostics = Objects.requireNonNull(extensionDiagnostics, "extensionDiagnostics");
            return this;
        }

        public Builder topicIssues(List<TopicIssue> topicIssues) {
            this.topicIssues = Objects.requireNonNull(topicIssues, "topicIssues");
            return this;
        }

        public Builder diagnostics(List<Diagnostic> diagnostics) {
            this.diagnostics = Objects.requireNonNull(diagnostics, "diagnostics");
            return this;
        }

        public VardeHealth build() {
            return new VardeHealth(status, nodeId, producerOnly, running, fenced, lastHeartbeatOk,
                lastHeartbeatAt, topicConfigDrifts, extensionDiagnostics, topicIssues, diagnostics);
        }
    }

    public enum Status {
        UP,
        DEGRADED,
        DOWN
    }

    /**
     * What is wrong with the queue: more tasks than {@link Varde.Builder#maxTotalQueueSize}, or tasks that have waited for a
     * minute while no running node handles the topic.
     */
    public enum IssueKind {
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
