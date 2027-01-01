package io.github.khopland.varde.ui;

import java.time.Instant;
import java.util.List;

import io.github.khopland.varde.DecodeCheck;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.TaskSummary;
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

    /** A finished task or dead letter of any topic. */
    record FinishedRow(
        String topic,
        String outcome,
        long taskId,
        String identifier,
        int failures,
        Instant completedAt,
        @Nullable String lastError
    ) {}

    record QueuedTaskDto(
        String topic,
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

    record TaskPayloadDto(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        boolean payloadBinary,
        JsonNode headers,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy
    ) {}

    record TaskDetailDto(TaskSummary summary, @Nullable TaskPayloadDto payload) {}

    record DeletedTopicDto(boolean deleted, long deadLetters, long outcomes) {}

    record PreviewDto(long count, List<TaskSummary> samples) {}

    static String decodeChecks(List<DecodeCheck> checks, boolean seesPayloads) {
        return write(checks.stream().map(c -> new DecodeCheckDto(c.taskId(), c.contentType(), c.decodes(),
            seesPayloads ? c.error() : c.decodes() ? null : "does not decode")).toList());
    }

    static String queuedTasks(List<QueuedTask> list) {
        return write(list.stream()
            .map(t -> new QueuedTaskDto(
                t.topic(),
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

    /** @param showPayload whether the payload may be seen, or only how large it is */
    static String taskDetail(TaskSummary summary, UiQueries.@Nullable TaskPayload payload, boolean showPayload) {
        TaskPayloadDto payloadDto = payload == null
            ? null
            : new TaskPayloadDto(
                payload.contentType(),
                showPayload ? payload.payloadText() : null,
                payload.payloadBytes(),
                payload.payloadTruncated(),
                payload.payloadBinary(),
                parseRawJson(payload.headersJson()),
                payload.priority(),
                payload.runAt(),
                payload.lockedBy()
            );
        return write(new TaskDetailDto(summary, payloadDto));
    }

    static String preview(long count, List<TaskSummary> samples) {
        return write(new PreviewDto(count, samples));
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
}
