package io.github.khopland.varde.ui;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Jackson-backed JSON encoders for {@link VardeUiServer} API responses. */
final class UiJson {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private UiJson() {}

    record TopicRow(
        String name,
        String ordering,
        long ready,
        long active,
        long scheduled,
        long suspended,
        long deadLetter,
        boolean paused
    ) {}

    record DeadLetterRow(long taskId, String identifier, int failures, Instant deadAt, @Nullable String lastError) {}

    record HealthDto(
        String status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        List<String> topicConfigDrifts
    ) {}

    record OutcomeDto(
        long taskId,
        String identifier,
        String outcome,
        int failures,
        Instant completedAt,
        @Nullable String lastError
    ) {}

    record QueuedTaskDto(
        long taskId,
        String identifier,
        String state,
        int priority,
        int claims,
        int failures,
        Instant runAt,
        @Nullable String node,
        boolean cancelRequested,
        @Nullable Integer progressPercent,
        @Nullable String progressDetail,
        @Nullable Instant progressAt
    ) {}

    /** Whether a dead letter's payload decodes; {@code error} only for those who see payloads, since it may quote them. */
    record DecodeCheckDto(long taskId, String contentType, boolean decodes, @Nullable String error) {}

    /** The log lines of an attempt are only for those who see payloads, since an application may log what is in them. */
    record AttemptDto(
        int attempt, Instant failedAt, @Nullable String node, VardeAdmin.AttemptKind kind, @Nullable String error,
        @Nullable String trace, List<VardeAdmin.LogLine> logs, boolean logsHidden
    ) {}

    record TaskPayloadDto(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        JsonNode headers,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy
    ) {}

    record TaskDetailDto(VardeAdmin.TaskSummary summary, @Nullable TaskPayloadDto payload) {}

    record RateLimitDto(String topic, int permits, long perMs, int burst, Instant updatedAt) {}

    record DeletedTopicDto(boolean deleted, long deadLetters, long outcomes) {}

    record PreviewDto(long count, List<VardeAdmin.TaskSummary> samples) {}

    static String health(VardeHealth h) {
        return write(new HealthDto(
            h.status().name(),
            h.nodeId(),
            h.running(),
            h.fenced(),
            h.lastHeartbeatOk(),
            h.topicConfigDrifts()
        ));
    }

    static String topics(List<TopicRow> rows) {
        return write(rows);
    }

    static String diagnosis(Diagnosis diagnosis) {
        return write(diagnosis);
    }

    static String actions(List<AdminAction> actions) {
        return write(actions);
    }

    static String explanation(TaskExplanation explanation) {
        return write(explanation);
    }

    static String attempts(List<VardeAdmin.AttemptError> list, boolean seesPayloads) {
        return write(list.stream().map(a -> new AttemptDto(a.attempt(), a.failedAt(), a.node(), a.kind(), a.error(), a.trace(),
            seesPayloads ? a.logs() : List.of(), !seesPayloads && !a.logs().isEmpty())).toList());
    }

    static String deadLetterRows(List<DeadLetterRow> list) {
        return write(list);
    }

    static String outcomes(List<VardeAdmin.CompletedTask> list) {
        return write(list.stream()
            .map(o -> new OutcomeDto(
                o.taskId(), o.identifier(), o.outcome().name(), o.failures(), o.completedAt(), o.lastError()
            ))
            .toList());
    }

    static String nodes(List<VardeAdmin.NodeInfo> list) {
        return write(list);
    }

    static String batches(List<BatchInfo> list) {
        return write(list);
    }

    static String batch(BatchInfo batch) {
        return write(batch);
    }

    static String decodeChecks(List<VardeAdmin.DecodeCheck> checks, boolean seesPayloads) {
        return write(checks.stream().map(c -> new DecodeCheckDto(c.taskId(), c.contentType(), c.decodes(),
            seesPayloads ? c.error() : c.decodes() ? null : "does not decode")).toList());
    }

    static String queuedTasks(List<VardeAdmin.QueuedTask> list) {
        return write(list.stream()
            .map(t -> new QueuedTaskDto(
                t.taskId(),
                t.identifier(),
                t.state().name(),
                t.priority(),
                t.claims(),
                t.failures(),
                t.runAt(),
                t.nodeName(),
                t.cancelRequestedAt() != null,
                t.progress() != null ? t.progress().percent() : null,
                t.progress() != null ? t.progress().detail() : null,
                t.progress() != null ? t.progress().reportedAt() : null
            ))
            .toList());
    }

    static String taskSummaries(List<VardeAdmin.TaskSummary> list) {
        return write(list);
    }

    /** @param showPayload whether the payload may be seen, or only how large it is */
    static String taskDetail(VardeAdmin.TaskSummary summary, UiQueries.@Nullable TaskPayload payload, boolean showPayload) {
        TaskPayloadDto payloadDto = payload == null
            ? null
            : new TaskPayloadDto(
                payload.contentType(),
                showPayload ? payload.payloadText() : null,
                payload.payloadBytes(),
                payload.payloadTruncated(),
                parseRawJson(payload.headersJson()),
                payload.priority(),
                payload.runAt(),
                payload.lockedBy()
            );
        return write(new TaskDetailDto(summary, payloadDto));
    }

    static String capabilities(UiQueries.Capabilities c) {
        return write(c);
    }

    static String deletedTopic(DeletedTopicDto deleted) {
        return write(deleted);
    }

    static String snapshots(List<VardeAdmin.TopicQueueSnapshot> list) {
        return write(list);
    }

    static String indexStats(List<VardeAdmin.IndexStats> list) {
        return write(list);
    }

    static String rateLimits(List<VardeAdmin.RateLimitOverride> list) {
        return write(list.stream().map(UiJson::toRateLimit).toList());
    }

    static String rateLimit(VardeAdmin.RateLimitOverride r) {
        return write(toRateLimit(r));
    }

    static String preview(long count, List<VardeAdmin.TaskSummary> samples) {
        return write(new PreviewDto(count, samples));
    }

    static String schedules(List<UiQueries.ScheduleRow> list) {
        return write(list);
    }

    private static RateLimitDto toRateLimit(VardeAdmin.RateLimitOverride r) {
        return new RateLimitDto(r.topic(), r.permits(), r.per().toMillis(), r.burst(), r.updatedAt());
    }

    private static JsonNode parseRawJson(String rawJson) {
        try {
            return MAPPER.readTree(rawJson);
        } catch (JacksonException e) {
            return MAPPER.getNodeFactory().stringNode(rawJson);
        }
    }

    static String write(Object value) {
        return MAPPER.writeValueAsString(value);
    }

    static JsonNode readTree(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Invalid JSON: " + e.getMessage(), e);
        }
    }
}
