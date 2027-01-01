package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.ManualTask;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.ReviveOptions;
import io.github.khopland.varde.SelectorScope;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TaskSummary;

import org.jspecify.annotations.Nullable;

/**
 * Request/response DTOs and selector/manual-task parsing helpers for {@link VardeAdminController}.
 */
final class VardeAdminRequests {

    private VardeAdminRequests() {}

    static List<ManualTask> toManualTasks(@Nullable List<@Nullable ManualTaskRequest> body) {
        if (body == null || body.isEmpty()) {
            throw new IllegalArgumentException("At least one task is required");
        }
        if (body.size() > TaskSelector.MAX_LIMIT) {
            throw new IllegalArgumentException("At most " + TaskSelector.MAX_LIMIT + " tasks may be pushed per request");
        }
        List<ManualTask> tasks = new ArrayList<>(body.size());
        for (ManualTaskRequest req : body) {
            if (req == null) {
                throw new IllegalArgumentException("Task entries must not be null");
            }
            if (req.identifier() == null || req.identifier().isBlank()) {
                throw new IllegalArgumentException("identifier is required and must not be blank");
            }
            tasks.add(ManualTask.builder(req.identifier())
                .contentType(req.contentType() != null ? req.contentType() : "json")
                .payload(req.payload() != null ? req.payload().getBytes(StandardCharsets.UTF_8) : null)
                .headers(req.headers() != null ? req.headers() : Map.of())
                .insertion(req.insertion() != null ? req.insertion() : Insertion.APPEND)
                .runAt(req.runAt())
                .suspended(Boolean.TRUE.equals(req.suspended()))
                .suspendReason(req.suspendReason())
                .build());
        }
        return tasks;
    }

    static long[] toLongArray(List<@Nullable Long> ids) {
        if (ids.size() > TaskSelector.MAX_LIMIT) {
            throw new IllegalArgumentException("taskIds may contain at most " + TaskSelector.MAX_LIMIT + " entries");
        }
        long[] out = new long[ids.size()];
        for (int i = 0; i < ids.size(); i++) {
            Long id = ids.get(i);
            if (id == null) {
                throw new IllegalArgumentException("taskIds must not contain null entries");
            }
            out[i] = id;
        }
        return out;
    }

    static TaskSelector toSelector(String topic, @Nullable SelectorFields body) {
        return toSelector(topic, body, 100);
    }

    /** The selector a request's filters describe; {@code defaultLimit} applies when it sets no limit. */
    static TaskSelector toSelector(String topic, @Nullable SelectorFields body, int defaultLimit) {
        TaskSelector.Builder b = TaskSelector.builder(topic)
            .limit(body != null && body.limit() != null ? body.limit() : defaultLimit);
        if (body == null) {
            return b.build();
        }
        if (body.identifier() != null) {
            b.identifier(body.identifier());
        }
        if (body.state() != null) {
            b.state(body.state());
        }
        if (body.errorContains() != null) {
            b.errorContains(body.errorContains());
        }
        if (body.errorSignature() != null) {
            b.errorSignature(body.errorSignature());
        }
        if (body.outcome() != null) {
            b.outcome(body.outcome());
        }
        if (body.headers() != null && !body.headers().isEmpty()) {
            b.headers(body.headers());
        }
        if (body.createdAfter() != null) {
            b.createdAfter(body.createdAfter());
        }
        if (body.createdBefore() != null) {
            b.createdBefore(body.createdBefore());
        }
        if (body.deadAfter() != null) {
            b.deadAfter(body.deadAfter());
        }
        if (body.deadBefore() != null) {
            b.deadBefore(body.deadBefore());
        }
        if (body.completedAfter() != null || body.completedBefore() != null) {
            b.completedBetween(body.completedAfter(), body.completedBefore());
        }
        if (body.afterTaskId() != null && body.afterTaskId() > 0) {
            b.afterTaskId(body.afterTaskId());
        }
        if (body.beforeTaskId() != null && body.beforeTaskId() > 0) {
            b.beforeTaskId(body.beforeTaskId());
        }
        return b.build();
    }

    /**
     * The filters a request body may carry to select tasks. A body without some of them leaves them out, which
     * selects on them not at all.
     */
    interface SelectorFields {
        @Nullable String identifier();

        default @Nullable QueueState state() {
            return null;
        }

        default @Nullable String errorContains() {
            return null;
        }

        default @Nullable String errorSignature() {
            return null;
        }

        default @Nullable TaskOutcome outcome() {
            return null;
        }

        @Nullable Map<String, String> headers();

        @Nullable Instant createdAfter();

        @Nullable Instant createdBefore();

        default @Nullable Instant deadAfter() {
            return null;
        }

        default @Nullable Instant deadBefore() {
            return null;
        }

        default @Nullable Instant completedAfter() {
            return null;
        }

        default @Nullable Instant completedBefore() {
            return null;
        }

        default @Nullable Long afterTaskId() {
            return null;
        }

        default @Nullable Long beforeTaskId() {
            return null;
        }

        @Nullable Integer limit();
    }

    record PauseRequest(@Nullable String reason, @Nullable String pausedBy) {}

    record DiscardDeadLettersRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable String reason,
        @Nullable String discardedBy
    ) implements SelectorFields {}

    record RevivePayloadRequest(@Nullable String contentType, @Nullable String payload) {}

    record ManualTaskRequest(
        @Nullable String identifier,
        @Nullable String contentType,
        @Nullable String payload,
        @Nullable Map<String, String> headers,
        @Nullable Insertion insertion,
        @Nullable Instant runAt,
        @Nullable Boolean suspended,
        @Nullable String suspendReason
    ) {}

    /** No queued task has these filters on errors and deaths. They are here to be refused rather than ignored. */
    record SuspendRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable Integer limit,
        @Nullable String reason
    ) implements SelectorFields {}

    record BulkActionRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore
    ) implements SelectorFields {
        BulkActionRequest(
            @Nullable List<@Nullable Long> taskIds,
            @Nullable String identifier,
            @Nullable String errorContains,
            @Nullable Integer limit
        ) {
            this(taskIds, identifier, errorContains, null, limit, null, null, null, null, null);
        }
    }

    record ReviveRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable Double ratePerSecond,
        @Nullable Integer burst,
        @Nullable Instant startAt
    ) implements SelectorFields {

        ReviveOptions options() {
            if (ratePerSecond == null) {
                if (burst != null || startAt != null) {
                    throw new IllegalArgumentException((burst != null ? "burst" : "startAt") + " needs a ratePerSecond");
                }
                return ReviveOptions.immediate();
            }
            return ReviveOptions.atRate(ratePerSecond, burst != null ? burst : 1).withStartAt(startAt);
        }
    }

    /** Refuses the same filters as {@link SuspendRequest}. */
    record RescheduleRequest(
        @Nullable Instant runAt,
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore
    ) implements SelectorFields {}

    record ConcurrencyRequest(
        @Nullable Integer perNode,
        @Nullable Integer globalMax,
        @Nullable Integer batchSize
    ) {
        ConcurrencyRequest(@Nullable Integer perNode) {
            this(perNode, null, null);
        }
    }

    record QueryRequest(
        @Nullable SelectorScope scope,
        @Nullable String identifier,
        @Nullable QueueState state,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable TaskOutcome outcome,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable Instant completedAfter,
        @Nullable Instant completedBefore,
        @Nullable Long afterTaskId,
        @Nullable Long beforeTaskId,
        @Nullable Integer limit,
        @Nullable Boolean descending
    ) implements SelectorFields {}

    record DryRunRequest(
        @Nullable SelectorScope scope,
        @Nullable String identifier,
        @Nullable QueueState state,
        @Nullable String errorContains,
        @Nullable String errorSignature,
        @Nullable TaskOutcome outcome,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable Instant completedAfter,
        @Nullable Instant completedBefore,
        @Nullable Long afterTaskId,
        @Nullable Long beforeTaskId
    ) implements SelectorFields {
        DryRunRequest(
            @Nullable SelectorScope scope,
            @Nullable String identifier,
            @Nullable QueueState state,
            @Nullable String errorContains,
            @Nullable TaskOutcome outcome,
            @Nullable Integer limit
        ) {
            this(scope, identifier, state, errorContains, null, outcome, limit,
                null, null, null, null, null, null, null, null, null);
        }
    }

    record DryRunResponse(
        long count,
        List<TaskSummary> preview
    ) {}
}
