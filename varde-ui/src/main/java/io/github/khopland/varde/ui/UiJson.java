package io.github.khopland.varde.ui;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
        long deadLetter,
        boolean paused
    ) {}

    record FamilyKeyRow(String key, boolean active, Instant updatedAt) {}

    record FamilyRow(String name, List<FamilyKeyRow> keys) {}

    record DeadLetterRow(long taskId, String identifier, int failures, Instant deadAt, @Nullable String lastError) {}

    record FamilyDto(String name, List<String> activeKeys, List<FamilyKeyRow> keys) {}

    record HealthDto(
        String status,
        long nodeId,
        boolean running,
        boolean fenced,
        boolean lastHeartbeatOk,
        List<String> missingPartitions,
        List<String> topicConfigDrifts
    ) {}

    record AttemptDto(int attempt, Instant failedAt, @Nullable String node, String kind, @Nullable String error) {}

    record OutcomeDto(
        long taskId,
        String identifier,
        String outcome,
        int failures,
        Instant completedAt,
        @Nullable String lastError
    ) {}

    record NodeDto(
        long id,
        String name,
        boolean alive,
        Instant startedAt,
        Instant heartbeatAt,
        Instant expiresAt,
        @Nullable Instant stoppedAt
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
        @Nullable Integer progress,
        boolean cancelRequested
    ) {}

    record TaskSummaryDto(
        long taskId,
        String topic,
        String identifier,
        String state,
        int claims,
        int failures,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant createdAt,
        @Nullable Instant completedAt,
        @Nullable String lastError,
        @Nullable Integer progress,
        @Nullable String progressMessage
    ) {}

    record TaskPayloadDto(
        String contentType,
        @Nullable String payloadText,
        int payloadBytes,
        boolean payloadTruncated,
        JsonNode headers,
        @Nullable Long batchId,
        @Nullable Integer priority,
        @Nullable Instant runAt,
        @Nullable String lockedBy,
        List<UiQueries.CheckpointRow> checkpoints
    ) {}

    record TaskDetailDto(TaskSummaryDto summary, @Nullable TaskPayloadDto payload) {}

    record SnapshotDto(
        String topic,
        long ready,
        long active,
        long scheduled,
        long deadLetter,
        long failing,
        @Nullable Instant oldestReadyAt,
        @Nullable Instant oldestFailingAt,
        Instant takenAt
    ) {}

    record IndexStatsDto(String name, long sizeBytes, double estimatedBloat, boolean valid) {}

    record RateLimitDto(String topic, int permits, long perMs, int burst, Instant updatedAt) {}

    record PreviewDto(long count, List<TaskSummaryDto> samples) {}

    record BatchDetailDto(UiQueries.BatchSummaryRow batch, List<UiQueries.BatchChildRow> children) {}

    record FlowRunDto(
        String id,
        String workflowName,
        String businessKey,
        String status,
        int workflowVersion,
        int generation,
        int failedActivations,
        @Nullable String parentRunId,
        boolean cancelRequested,
        @Nullable JsonNode errorJson,
        Instant createdAt,
        Instant updatedAt,
        @Nullable Instant finishedAt
    ) {}

    record FlowEventDto(
        int generation,
        String branchPath,
        int seq,
        String kind,
        String name,
        String status,
        int attempt,
        @Nullable String valueType,
        @Nullable String payloadText,
        @Nullable JsonNode errorJson,
        @Nullable Integer durationMs,
        Instant createdAt
    ) {}

    record FlowRunDetailDto(
        FlowRunDto run,
        @Nullable String inputText,
        @Nullable String outputText,
        List<FlowEventDto> events,
        List<UiQueries.FlowStateRow> state,
        List<UiQueries.FlowSignalRow> signals,
        List<FlowRunDto> children
    ) {}

    static String families(List<FamilyRow> rows) {
        return write(rows.stream()
            .map(f -> new FamilyDto(
                f.name(),
                f.keys().stream().filter(FamilyKeyRow::active).map(FamilyKeyRow::key).toList(),
                f.keys()
            ))
            .toList());
    }

    static String health(VardeHealth h) {
        return write(new HealthDto(
            h.status().name(),
            h.nodeId(),
            h.running(),
            h.fenced(),
            h.lastHeartbeatOk(),
            h.missingPartitions(),
            h.topicConfigDrifts()
        ));
    }

    static String topics(List<TopicRow> rows) {
        return write(rows);
    }

    static String attempts(List<VardeAdmin.AttemptError> list) {
        return write(list.stream()
            .map(a -> new AttemptDto(a.attempt(), a.failedAt(), a.node(), a.kind().name(), a.error()))
            .toList());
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

    static String outcomeCounts(VardeAdmin.OutcomeCounts counts) {
        Map<String, Long> result = new LinkedHashMap<>();
        result.put("total", counts.total());
        counts.counts().forEach((outcome, n) -> result.put(outcome.name(), n));
        return write(result);
    }

    static String nodes(List<VardeAdmin.NodeInfo> list) {
        return write(list.stream()
            .map(n -> new NodeDto(
                n.id(), n.name(), n.alive(), n.startedAt(), n.heartbeatAt(), n.expiresAt(), n.stoppedAt()
            ))
            .toList());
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
                t.progress(),
                t.cancelRequestedAt() != null
            ))
            .toList());
    }

    static String taskSummaries(List<VardeAdmin.TaskSummary> list) {
        return write(list.stream().map(UiJson::toTaskSummary).toList());
    }

    static String taskDetail(VardeAdmin.TaskSummary summary, UiQueries.@Nullable TaskPayload payload) {
        TaskPayloadDto payloadDto = payload == null
            ? null
            : new TaskPayloadDto(
                payload.contentType(),
                payload.payloadText(),
                payload.payloadBytes(),
                payload.payloadTruncated(),
                parseRawJson(payload.headersJson()),
                payload.batchId(),
                payload.priority(),
                payload.runAt(),
                payload.lockedBy(),
                payload.checkpoints()
            );
        return write(new TaskDetailDto(toTaskSummary(summary), payloadDto));
    }

    static String capabilities(UiQueries.Capabilities c) {
        return write(c);
    }

    static String snapshots(List<VardeAdmin.TopicQueueSnapshot> list) {
        return write(list.stream()
            .map(s -> new SnapshotDto(
                s.topic(),
                s.ready(),
                s.active(),
                s.scheduled(),
                s.deadLetter(),
                s.failing(),
                s.oldestReadyAt(),
                s.oldestFailingAt(),
                s.takenAt()
            ))
            .toList());
    }

    static String indexStats(List<VardeAdmin.IndexStats> list) {
        return write(list.stream()
            .map(s -> new IndexStatsDto(s.name(), s.sizeBytes(), s.estimatedBloat(), s.valid()))
            .toList());
    }

    static String rateLimits(List<VardeAdmin.RateLimitOverride> list) {
        return write(list.stream().map(UiJson::toRateLimit).toList());
    }

    static String rateLimit(VardeAdmin.RateLimitOverride r) {
        return write(toRateLimit(r));
    }

    static String preview(long count, List<VardeAdmin.TaskSummary> samples) {
        return write(new PreviewDto(count, samples.stream().map(UiJson::toTaskSummary).toList()));
    }

    static String batches(List<UiQueries.BatchSummaryRow> list) {
        return write(list);
    }

    static String batchDetail(UiQueries.BatchSummaryRow batch, List<UiQueries.BatchChildRow> children) {
        return write(new BatchDetailDto(batch, children));
    }

    static String flowCounts(List<UiQueries.FlowWorkflowCountsRow> list) {
        return write(list);
    }

    static String flowRuns(List<UiQueries.FlowRunRow> list) {
        return write(list.stream().map(UiJson::toFlowRun).toList());
    }

    static String flowRunDetail(UiQueries.FlowRunDetail d) {
        return write(new FlowRunDetailDto(
            toFlowRun(d.run()),
            d.inputText(),
            d.outputText(),
            d.events().stream().map(UiJson::toFlowEvent).toList(),
            d.state(),
            d.signals(),
            d.children().stream().map(UiJson::toFlowRun).toList()
        ));
    }

    static String feeds(List<UiQueries.FeedSummaryRow> list) {
        return write(list);
    }

    static String feedDetail(UiQueries.FeedDetail d) {
        return write(d);
    }

    static String schedules(List<UiQueries.ScheduleRow> list) {
        return write(list);
    }

    static String quote(String s) {
        return MAPPER.writeValueAsString(s);
    }

    private static TaskSummaryDto toTaskSummary(VardeAdmin.TaskSummary t) {
        return new TaskSummaryDto(
            t.taskId(),
            t.topic(),
            t.identifier(),
            t.state(),
            t.claims(),
            t.failures(),
            t.parentId(),
            t.rootId(),
            t.createdAt(),
            t.completedAt(),
            t.lastError(),
            t.progress(),
            t.progressMessage()
        );
    }

    private static RateLimitDto toRateLimit(VardeAdmin.RateLimitOverride r) {
        return new RateLimitDto(r.topic(), r.permits(), r.per().toMillis(), r.burst(), r.updatedAt());
    }

    private static FlowRunDto toFlowRun(UiQueries.FlowRunRow r) {
        return new FlowRunDto(
            r.id(),
            r.workflowName(),
            r.businessKey(),
            r.status(),
            r.workflowVersion(),
            r.generation(),
            r.failedActivations(),
            r.parentRunId(),
            r.cancelRequested(),
            parseOptRawJson(r.errorJson()),
            r.createdAt(),
            r.updatedAt(),
            r.finishedAt()
        );
    }

    private static FlowEventDto toFlowEvent(UiQueries.FlowEventRow e) {
        return new FlowEventDto(
            e.generation(),
            e.branchPath(),
            e.seq(),
            e.kind(),
            e.name(),
            e.status(),
            e.attempt(),
            e.valueType(),
            e.payloadText(),
            parseOptRawJson(e.errorJson()),
            e.durationMs(),
            e.createdAt()
        );
    }

    private static @Nullable JsonNode parseOptRawJson(@Nullable String rawJson) {
        return rawJson == null ? null : parseRawJson(rawJson);
    }

    private static JsonNode parseRawJson(String rawJson) {
        try {
            return MAPPER.readTree(rawJson);
        } catch (JacksonException e) {
            return MAPPER.getNodeFactory().stringNode(rawJson);
        }
    }

    private static String write(Object value) {
        return MAPPER.writeValueAsString(value);
    }
}
