package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

/**
 * Spring MVC REST controller exposing {@link VardeAdmin} operations on the application's own servlet container
 * (inheriting Spring Security, tracing, and Jackson configuration).
 *
 * <p>Opt-in via {@code varde.admin.enabled=true}, mounted at {@code varde.admin.path} (default {@code /varde/admin}).
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}")
public class VardeAdminController {

    private final Varde varde;
    private final VardeAdmin admin;
    private final RateLimitPreconditions preconditions;

    /** Runs each query with the default {@code varde.admin.query-timeout}; the constructor Spring uses when it scans this class. */
    @Autowired
    public VardeAdminController(Varde varde) {
        this(varde, VardeAdminProperties.DEFAULT_QUERY_TIMEOUT);
    }

    /** @param queryTimeout timeout for each admin query; {@link Duration#ZERO} runs them without one */
    public VardeAdminController(Varde varde, Duration queryTimeout) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.admin = Objects.requireNonNull(queryTimeout, "queryTimeout").isZero()
            ? varde.admin()
            : varde.admin().withQueryTimeout(queryTimeout);
        this.preconditions = new RateLimitPreconditions(admin);
    }

    /** The admin API for whoever sent the request, whose name goes into its history if they are signed in. */
    private VardeAdmin caller() {
        Principal user = RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attributes
            ? attributes.getRequest().getUserPrincipal() : null;
        return user == null || user.getName() == null || user.getName().isBlank() ? admin : admin.by(user.getName());
    }

    @GetMapping("/health")
    public VardeHealth health() {
        return varde.health();
    }

    @GetMapping("/diagnose")
    public Diagnosis diagnose() {
        return admin.diagnose();
    }

    /** What was done by hand to a task, to a topic, or to anything, latest first. */
    @GetMapping("/history")
    public List<AdminAction> history(
        @RequestParam(required = false) @Nullable Long taskId,
        @RequestParam(required = false) @Nullable String topic,
        @RequestParam(required = false) @Nullable Long before,
        @RequestParam(defaultValue = "100") int limit
    ) {
        if (taskId != null && topic != null) {
            throw new IllegalArgumentException("Ask about a taskId or a topic, not both");
        }
        AdminHistory history = admin.history();
        return taskId != null ? history.ofTask(taskId, before, limit)
            : topic != null ? history.ofTopic(topic, before, limit) : history.latest(before, limit);
    }

    @GetMapping("/topics")
    public List<VardeAdmin.TopicInfo> topics() {
        return admin.cluster().topics();
    }

    @GetMapping("/topics/{topic}/stats")
    public VardeAdmin.TopicStats stats(@PathVariable String topic) {
        return admin.topic(topic).stats();
    }

    @GetMapping("/topics/{topic}/dead-letters")
    public List<VardeAdmin.DeadLetterTask> deadLetters(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).deadLetters(afterTaskId, limit);
    }

    @GetMapping("/topics/{topic}/suspended")
    public List<VardeAdmin.QueuedTask> suspendedTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).queuedTasks(VardeAdmin.QueueState.SUSPENDED, afterTaskId, limit);
    }

    @GetMapping("/topics/{topic}/active")
    public List<VardeAdmin.ActiveTaskInfo> activeTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).activeTasks(limit);
    }

    @PostMapping("/topics/{topic}/tasks")
    public Map<String, List<Long>> pushRaw(
        @PathVariable String topic,
        @RequestBody @Nullable List<@Nullable ManualTaskRequest> body
    ) {
        if (body == null || body.isEmpty()) {
            throw new IllegalArgumentException("At least one task is required");
        }
        List<VardeAdmin.ManualTask> tasks = new ArrayList<>(body.size());
        for (ManualTaskRequest req : body) {
            if (req == null) {
                throw new IllegalArgumentException("Task entries must not be null");
            }
            if (req.identifier() == null || req.identifier().isBlank()) {
                throw new IllegalArgumentException("identifier is required and must not be blank");
            }
            tasks.add(new VardeAdmin.ManualTask(
                req.identifier(),
                req.contentType() != null ? req.contentType() : "json",
                req.payload() != null ? req.payload().getBytes(StandardCharsets.UTF_8) : null,
                req.headers() != null ? req.headers() : Map.of(),
                req.insertion() != null ? req.insertion() : Insertion.APPEND,
                req.runAt(),
                Boolean.TRUE.equals(req.suspended()),
                req.suspendReason()
            ));
        }
        return Map.of("taskIds", caller().topic(topic).pushRaw(tasks));
    }

    @PostMapping("/topics/{topic}/pause")
    public Map<String, Boolean> pause(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable PauseRequest body
    ) {
        boolean paused = body != null
            ? caller().topic(topic).pause(body.reason(), body.pausedBy())
            : caller().topic(topic).pause();
        return Map.of("paused", paused);
    }

    @PostMapping("/topics/{topic}/resume")
    public Map<String, Boolean> resume(@PathVariable String topic) {
        return Map.of("resumed", caller().topic(topic).resume());
    }

    @PostMapping("/topics/{topic}/dead-letters/revive")
    public Map<String, Integer> reviveDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int revived = tasks(topic, body == null ? null : body.taskIds(), body).revive();
        return Map.of("revived", revived);
    }

    /**
     * Revives a dead letter with the payload in the body, stored as {@code contentType} (that of the dead letter's codec,
     * {@code json} unless said otherwise). 404 if it is not a dead letter, 400 if this node runs the topic's handler and it
     * cannot read the payload.
     */
    @PostMapping("/dead-letters/{taskId}/revive-with-payload")
    public ResponseEntity<Map<String, Long>> reviveWithPayload(
        @PathVariable long taskId,
        @RequestBody RevivePayloadRequest body
    ) {
        if (body == null) {
            throw new IllegalArgumentException("A body with the new payload is required");
        }
        return caller().reviveWithPayload(taskId, body.contentType() != null ? body.contentType() : "json",
                body.payload() != null ? body.payload().getBytes(StandardCharsets.UTF_8) : null)
            .map(id -> ResponseEntity.ok(Map.of("taskId", id)))
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /**
     * Whether the payloads of the selected dead letters decode with the codec of this node's handler, changing nothing.
     * 409 if this node does not run the topic's handler.
     */
    @PostMapping("/topics/{topic}/dead-letters/decode-check")
    public ResponseEntity<?> decodeCheck(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        if (body != null && body.taskIds() != null) {
            throw new IllegalArgumentException("decode-check takes filters, not taskIds");
        }
        try {
            return ResponseEntity.ok(admin.checkDecode(toSelector(topic, body)));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(Map.of("error", Objects.requireNonNullElse(e.getMessage(), "unknown_codec")));
        }
    }

    @PostMapping("/topics/{topic}/dead-letters/discard")
    public Map<String, Integer> discardDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable DiscardDeadLettersRequest body
    ) {
        String reason = body != null ? body.reason() : null;
        String discardedBy = body != null ? body.discardedBy() : null;
        int discarded = tasks(topic, body == null ? null : body.taskIds(), body).discard(reason, discardedBy);
        return Map.of("discarded", discarded);
    }

    @PostMapping("/topics/{topic}/suspend")
    public Map<String, Integer> suspend(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable SuspendRequest body
    ) {
        String reason = body != null ? body.reason() : null;
        int suspended = tasks(topic, body == null ? null : body.taskIds(), body).suspend(reason);
        return Map.of("suspended", suspended);
    }

    @PostMapping("/topics/{topic}/suspended/resume")
    public Map<String, Integer> resumeSuspended(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int resumed = tasks(topic, body == null ? null : body.taskIds(), body).resume();
        return Map.of("resumed", resumed);
    }

    @PostMapping("/topics/{topic}/cancel")
    public Map<String, Integer> cancel(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int cancelled = tasks(topic, body == null ? null : body.taskIds(), body).cancel();
        return Map.of("cancelled", cancelled);
    }

    @PostMapping("/topics/{topic}/run-now")
    public Map<String, Integer> runNow(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int promoted = tasks(topic, body == null ? null : body.taskIds(), body).runNow();
        return Map.of("promoted", promoted);
    }

    @PostMapping("/topics/{topic}/reschedule")
    public Map<String, Integer> reschedule(
        @PathVariable String topic,
        @RequestBody @Nullable RescheduleRequest body
    ) {
        if (body == null || body.runAt() == null) {
            throw new IllegalArgumentException("runAt is required");
        }
        return Map.of("rescheduled", tasks(topic, body.taskIds(), body).reschedule(body.runAt()));
    }

    @GetMapping("/nodes")
    public List<VardeAdmin.NodeInfo> nodes() {
        return admin.cluster().nodes();
    }

    @GetMapping("/batches")
    public List<BatchInfo> batches(
        @RequestParam(defaultValue = "false") boolean running,
        @RequestParam(required = false) @Nullable Long before,
        @RequestParam(defaultValue = "100") int limit
    ) {
        return admin.batches().list(running, before, limit);
    }

    @GetMapping("/batches/{batchId}")
    public ResponseEntity<BatchInfo> batch(@PathVariable long batchId) {
        return admin.batches().get(batchId)
            .map(ResponseEntity::ok)
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping("/batches/{batchId}/cancel")
    public Map<String, Boolean> cancelBatch(@PathVariable long batchId) {
        return Map.of("cancelled", caller().batches().cancel(batchId));
    }

    @GetMapping("/snapshots")
    public List<VardeAdmin.TopicQueueSnapshot> snapshots() {
        return admin.cluster().queueSnapshots();
    }

    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<VardeAdmin.TaskSummary> task(@PathVariable long taskId) {
        return admin.find(taskId)
            .map(ResponseEntity::ok)
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/tasks/{taskId}/explain")
    public ResponseEntity<TaskExplanation> explain(@PathVariable long taskId) {
        return admin.explain(taskId)
            .map(ResponseEntity::ok)
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/tasks/{taskId}/lineage")
    public List<VardeAdmin.TaskSummary> lineage(
        @PathVariable long taskId,
        @RequestParam(defaultValue = "1000") int limit
    ) {
        return admin.lineage(taskId, limit);
    }

    @GetMapping("/resolve-task-id")
    public ResponseEntity<Map<String, Long>> resolveTaskId(
        @RequestParam Instant timestamp,
        @RequestParam(defaultValue = "false") boolean preceding
    ) {
        return admin.resolveTaskId(timestamp, preceding)
            .map(id -> ResponseEntity.ok(Map.of("taskId", id)))
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping("/topics/{topic}/query")
    public List<VardeAdmin.TaskSummary> query(
        @PathVariable String topic,
        @RequestBody QueryRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        return admin.query(body.scope(), toSelector(topic, body, 50), Boolean.TRUE.equals(body.descending()));
    }

    @PostMapping("/topics/{topic}/dry-run")
    public DryRunResponse dryRun(
        @PathVariable String topic,
        @RequestBody DryRunRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        VardeAdmin.Selector selector = toSelector(topic, body, 50);
        long count = admin.count(body.scope(), selector);
        List<VardeAdmin.TaskSummary> preview = admin.preview(body.scope(), selector);
        return new DryRunResponse(count, preview);
    }

    @GetMapping("/rate-limits")
    public List<VardeAdmin.RateLimitOverride> rateLimits() {
        return admin.cluster().rateLimits();
    }

    @GetMapping("/rate-limits/{topic}")
    public ResponseEntity<VardeAdmin.RateLimitOverride> rateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) @Nullable String ifNoneMatch
    ) {
        Optional<VardeAdmin.RateLimitOverride> found = admin.topic(topic).rateLimit();
        if (found.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        VardeAdmin.RateLimitOverride override = found.get();
        String etag = formatEtag(override.revision());
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            if (RateLimitPreconditions.ifNoneMatches(ifNoneMatch, override.revision())) {
                return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
            }
        }
        return ResponseEntity.ok().eTag(etag).body(override);
    }

    @PutMapping("/rate-limits/{topic}")
    public ResponseEntity<VardeAdmin.RateLimitOverride> setRateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) @Nullable String ifMatch,
        @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) @Nullable String ifNoneMatch,
        @RequestBody RateLimitRequest body
    ) {
        if (body == null || body.per() == null) {
            throw new IllegalArgumentException("per is required");
        }
        String ifMatchHeader = (ifMatch != null && !ifMatch.isBlank()) ? ifMatch : null;
        String ifNoneMatchHeader = (ifNoneMatch != null && !ifNoneMatch.isBlank()) ? ifNoneMatch : null;
        if (ifMatchHeader != null && ifNoneMatchHeader != null) {
            throw new IllegalArgumentException("Cannot specify both If-Match and If-None-Match");
        }
        Long expectedRevision = body.expectedRevision();
        if (ifMatchHeader != null) {
            expectedRevision = preconditions.ifMatchRevision(topic, ifMatchHeader, expectedRevision);
        } else if (ifNoneMatchHeader != null) {
            expectedRevision = preconditions.ifNoneMatchRevision(topic, ifNoneMatchHeader, expectedRevision);
        }
        int burst = body.burst() != null ? body.burst() : body.permits();
        try {
            VardeAdmin.RateLimitOverride saved = caller().topic(topic)
                .setRateLimit(body.permits(), body.per(), burst, body.updatedBy(), expectedRevision);
            return ResponseEntity.ok().eTag(formatEtag(saved.revision())).body(saved);
        } catch (VardeAdmin.RateLimitConflictException ex) {
            if (ifMatchHeader != null || ifNoneMatchHeader != null) {
                throw new PreconditionFailedException(
                    ex.getMessage() != null ? ex.getMessage() : "Rate limit precondition failed");
            }
            throw ex;
        }
    }

    @DeleteMapping("/rate-limits/{topic}")
    public Map<String, Boolean> clearRateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) @Nullable String ifMatch,
        @RequestParam(required = false) @Nullable Long expectedRevision
    ) {
        String ifMatchHeader = (ifMatch != null && !ifMatch.isBlank()) ? ifMatch : null;
        Long effectiveRevision = ifMatchHeader != null
            ? preconditions.ifMatchRevision(topic, ifMatchHeader, expectedRevision)
            : expectedRevision;
        try {
            boolean cleared = caller().topic(topic).clearRateLimit(effectiveRevision);
            if (ifMatchHeader != null && !cleared) {
                throw new PreconditionFailedException("No rate limit override exists for topic '" + topic + "'");
            }
            return Map.of("cleared", cleared);
        } catch (VardeAdmin.RateLimitConflictException ex) {
            if (ifMatchHeader != null) {
                throw new PreconditionFailedException(
                    ex.getMessage() != null ? ex.getMessage() : "Rate limit precondition failed");
            }
            throw ex;
        }
    }

    @GetMapping("/concurrency")
    public List<VardeAdmin.ConcurrencyOverride> concurrencies() {
        return admin.cluster().concurrencies();
    }

    @GetMapping("/concurrency/{topic}")
    public ResponseEntity<VardeAdmin.ConcurrencyOverride> concurrency(@PathVariable String topic) {
        return ResponseEntity.of(admin.topic(topic).concurrency());
    }

    @PutMapping("/concurrency/{topic}")
    public VardeAdmin.ConcurrencyOverride setConcurrency(@PathVariable String topic, @RequestBody ConcurrencyRequest body) {
        return caller().topic(topic).setConcurrency(body.perNode(), body.cluster());
    }

    @DeleteMapping("/concurrency/{topic}")
    public Map<String, Boolean> clearConcurrency(@PathVariable String topic) {
        return Map.of("cleared", caller().topic(topic).clearConcurrency());
    }

    @ExceptionHandler(PreconditionFailedException.class)
    ResponseEntity<Map<String, String>> handlePreconditionFailed(PreconditionFailedException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Precondition failed";
        return ResponseEntity.status(HttpStatus.PRECONDITION_FAILED).body(Map.of("error", message));
    }

    @ExceptionHandler(VardeAdmin.RateLimitConflictException.class)
    public ResponseEntity<Map<String, String>> handleRateLimitConflict(VardeAdmin.RateLimitConflictException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Rate limit revision conflict";
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", message));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    /** The tasks with these ids, none if the list is empty, or those that match the filters if there is no list. */
    private TaskAdmin tasks(String topic, @Nullable List<@Nullable Long> taskIds, @Nullable SelectorFields filters) {
        return taskIds != null ? caller().topic(topic).tasks(toLongArray(taskIds)) : caller().tasks(toSelector(topic, filters));
    }

    private static long[] toLongArray(List<@Nullable Long> ids) {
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

    private static VardeAdmin.Selector toSelector(String topic, @Nullable SelectorFields body) {
        return toSelector(topic, body, 100);
    }

    /** The selector a request's filters describe; {@code defaultLimit} applies when it sets no limit. */
    private static VardeAdmin.Selector toSelector(String topic, @Nullable SelectorFields body, int defaultLimit) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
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

        default VardeAdmin.@Nullable QueueState state() {
            return null;
        }

        default @Nullable String errorContains() {
            return null;
        }

        default VardeAdmin.@Nullable Outcome outcome() {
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

    private static String formatEtag(long revision) {
        return "\"" + revision + "\"";
    }

    static final class PreconditionFailedException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        PreconditionFailedException(String message) {
            super(message);
        }
    }

    public record PauseRequest(@Nullable String reason, @Nullable String pausedBy) {}

    public record DiscardDeadLettersRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable String reason,
        @Nullable String discardedBy
    ) implements SelectorFields {}

    public record RevivePayloadRequest(@Nullable String contentType, @Nullable String payload) {}

    public record ManualTaskRequest(
        @Nullable String identifier,
        @Nullable String contentType,
        @Nullable String payload,
        @Nullable Map<String, String> headers,
        @Nullable Insertion insertion,
        @Nullable Instant runAt,
        @Nullable Boolean suspended,
        @Nullable String suspendReason
    ) {}

    public record SuspendRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Integer limit,
        @Nullable String reason
    ) implements SelectorFields {}

    public record BulkActionRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore
    ) implements SelectorFields {
        public BulkActionRequest(
            @Nullable List<@Nullable Long> taskIds,
            @Nullable String identifier,
            @Nullable String errorContains,
            @Nullable Integer limit
        ) {
            this(taskIds, identifier, errorContains, limit, null, null, null);
        }
    }

    public record RescheduleRequest(
        @Nullable Instant runAt,
        @Nullable String identifier,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable List<@Nullable Long> taskIds,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore
    ) implements SelectorFields {
        public RescheduleRequest(
            @Nullable Instant runAt,
            @Nullable String identifier,
            @Nullable Integer limit,
            @Nullable Map<String, String> headers
        ) {
            this(runAt, identifier, limit, headers, null, null, null);
        }

        public RescheduleRequest(
            @Nullable Instant runAt,
            @Nullable String identifier,
            @Nullable Integer limit
        ) {
            this(runAt, identifier, limit, null);
        }
    }

    public record RateLimitRequest(
        int permits,
        @Nullable Duration per,
        @Nullable Integer burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) {
        public RateLimitRequest(int permits, @Nullable Duration per, @Nullable Integer burst) {
            this(permits, per, burst, null, null);
        }
    }

    public record ConcurrencyRequest(@Nullable Integer perNode, @Nullable Integer cluster) {}

    public record QueryRequest(
        VardeAdmin.@Nullable SelectorScope scope,
        @Nullable String identifier,
        VardeAdmin.@Nullable QueueState state,
        @Nullable String errorContains,
        VardeAdmin.@Nullable Outcome outcome,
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

    public record DryRunRequest(
        VardeAdmin.@Nullable SelectorScope scope,
        @Nullable String identifier,
        VardeAdmin.@Nullable QueueState state,
        @Nullable String errorContains,
        VardeAdmin.@Nullable Outcome outcome,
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
        public DryRunRequest(
            VardeAdmin.@Nullable SelectorScope scope,
            @Nullable String identifier,
            VardeAdmin.@Nullable QueueState state,
            @Nullable String errorContains,
            VardeAdmin.@Nullable Outcome outcome,
            @Nullable Integer limit
        ) {
            this(scope, identifier, state, errorContains, outcome, limit,
                null, null, null, null, null, null, null, null, null);
        }
    }

    public record DryRunResponse(
        long count,
        List<VardeAdmin.TaskSummary> preview
    ) {}
}
