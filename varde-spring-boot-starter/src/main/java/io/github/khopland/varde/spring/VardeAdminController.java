package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.AttemptError;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.ConcurrencyOverride;
import io.github.khopland.varde.DeadLetterGroup;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.ExportOptions;
import io.github.khopland.varde.IndexStats;
import io.github.khopland.varde.NodeInfo;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.ReviveOptions;
import io.github.khopland.varde.ReviveResult;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TaskSelector;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicInUseException;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.spring.VardeAdminRequests.BulkActionRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.ConcurrencyRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.DiscardDeadLettersRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.DryRunRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.DryRunResponse;
import io.github.khopland.varde.spring.VardeAdminRequests.ManualTaskRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.PauseRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.QueryRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.RescheduleRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.RevivePayloadRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.ReviveRequest;
import io.github.khopland.varde.spring.VardeAdminRequests.SelectorFields;
import io.github.khopland.varde.spring.VardeAdminRequests.SuspendRequest;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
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

    private static final int MAX_PAGE_LIMIT = 500;
    private static final int MAX_LINEAGE_LIMIT = 1_000;

    private final Varde varde;
    private final VardeAdmin admin;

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
        int boundedLimit = requireLimit(limit, MAX_PAGE_LIMIT);
        AdminHistory history = admin.history();
        return taskId != null ? history.ofTask(taskId, before, boundedLimit)
            : topic != null ? history.ofTopic(topic, before, boundedLimit) : history.latest(before, boundedLimit);
    }

    @GetMapping("/topics")
    public List<TopicInfo> topics() {
        return admin.cluster().topics();
    }

    /** Deletes a retired topic with its history. 404 if there is none, 409 if something still uses it. */
    @DeleteMapping("/topics/{topic}")
    public ResponseEntity<?> deleteTopic(@PathVariable String topic) {
        try {
            return ResponseEntity.of(caller().topic(topic).delete());
        } catch (TopicInUseException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(Map.of("error", Objects.requireNonNullElse(e.getMessage(), "topic_in_use")));
        }
    }

    @GetMapping("/topics/{topic}/stats")
    public TopicStats stats(@PathVariable String topic) {
        return admin.topic(topic).stats();
    }

    @GetMapping("/topics/{topic}/dead-letters")
    public List<DeadLetterTask> deadLetters(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).deadLetters(afterTaskId, requireLimit(limit, MAX_PAGE_LIMIT));
    }

    /** The dead letters by what went wrong, the most frequent first. The {@code signature} is a filter of the bulk actions. */
    @GetMapping("/topics/{topic}/dead-letters/groups")
    public List<DeadLetterGroup> deadLetterGroups(
        @PathVariable String topic,
        @RequestParam(defaultValue = "100") int limit
    ) {
        return admin.topic(topic).deadLetterGroups(requireLimit(limit, MAX_PAGE_LIMIT));
    }

    @GetMapping("/topics/{topic}/suspended")
    public List<QueuedTask> suspendedTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).queuedTasks(QueueState.SUSPENDED, afterTaskId, requireLimit(limit, MAX_PAGE_LIMIT));
    }

    @GetMapping("/topics/{topic}/active")
    public List<QueuedTask> activeTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.topic(topic).activeTasks(requireLimit(limit, MAX_PAGE_LIMIT));
    }

    @PostMapping("/topics/{topic}/tasks")
    public Map<String, List<Long>> pushRaw(
        @PathVariable String topic,
        @RequestBody @Nullable List<@Nullable ManualTaskRequest> body
    ) {
        return Map.of("taskIds", caller().topic(topic).pushRaw(VardeAdminRequests.toManualTasks(body)));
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

    /** All at once, or some each second if the body has {@code ratePerSecond}. */
    @PostMapping("/topics/{topic}/dead-letters/revive")
    public ReviveResult reviveDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable ReviveRequest body
    ) {
        return tasks(topic, body == null ? null : body.taskIds(), body)
            .revive(body == null ? ReviveOptions.immediate() : body.options());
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
    public List<NodeInfo> nodes() {
        return admin.cluster().nodes();
    }

    @GetMapping("/batches")
    public List<BatchInfo> batches(
        @RequestParam(defaultValue = "false") boolean running,
        @RequestParam(required = false) @Nullable Long before,
        @RequestParam(defaultValue = "100") int limit
    ) {
        return admin.batches().list(running, before, requireLimit(limit, MAX_PAGE_LIMIT));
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

    @GetMapping("/batches/by-key/{key}")
    public ResponseEntity<BatchInfo> batchByKey(@PathVariable String key) {
        return admin.batches().findByKey(key)
            .map(ResponseEntity::ok)
            .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping("/batches/by-key/{key}/cancel")
    public Map<String, Boolean> cancelBatchByKey(@PathVariable String key) {
        return Map.of("cancelled", caller().batches().cancelByKey(key));
    }

    @GetMapping("/index-stats")
    public List<IndexStats> indexStats() {
        return admin.cluster().indexStats();
    }

    @GetMapping("/snapshots")
    public List<TopicQueueSnapshot> snapshots() {
        return admin.cluster().queueSnapshots();
    }

    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<TaskSummary> task(@PathVariable long taskId) {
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

    /** The latest failed attempts, newest first. */
    @GetMapping("/tasks/{taskId}/attempts")
    public List<AttemptError> attempts(@PathVariable long taskId) {
        return admin.attemptErrors(taskId);
    }

    /** Everything there is to know about a task as one JSON document, which {@code TestTask} can replay in a test. */
    @GetMapping(path = "/tasks/{taskId}/export", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> export(
        @PathVariable long taskId,
        @RequestParam(defaultValue = "false") boolean omitPayload,
        @RequestParam(defaultValue = "false") boolean redactAllHeaders,
        @RequestParam(required = false) @Nullable List<String> redactHeaders,
        @RequestParam(defaultValue = "false") boolean omitOnce,
        @RequestParam(defaultValue = "false") boolean omitSignals,
        @RequestParam(defaultValue = "false") boolean omitTraces
    ) {
        ExportOptions.Builder options = ExportOptions.builder();
        if (omitPayload) {
            options.omitPayload();
        }
        if (redactAllHeaders) {
            options.redactAllHeaders();
        }
        if (redactHeaders != null) {
            redactHeaders.stream().filter(header -> !header.isBlank()).forEach(header -> options.redactHeader(header.strip()));
        }
        if (omitOnce) {
            options.omitOnceResults();
        }
        if (omitSignals) {
            options.omitSignals();
        }
        if (omitTraces) {
            options.omitErrorTraces();
        }
        return ResponseEntity.of(admin.exportTask(taskId, options.build()).map(TaskExport::toJson));
    }

    @GetMapping("/tasks/{taskId}/lineage")
    public List<TaskSummary> lineage(
        @PathVariable long taskId,
        @RequestParam(defaultValue = "1000") int limit
    ) {
        return admin.lineage(taskId, requireLimit(limit, MAX_LINEAGE_LIMIT));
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
    public List<TaskSummary> query(
        @PathVariable String topic,
        @RequestBody QueryRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        return admin.query(body.scope(), VardeAdminRequests.toSelector(topic, body, 50), Boolean.TRUE.equals(body.descending()));
    }

    @PostMapping("/topics/{topic}/dry-run")
    public DryRunResponse dryRun(
        @PathVariable String topic,
        @RequestBody DryRunRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        TaskSelector selector = VardeAdminRequests.toSelector(topic, body, 50);
        long count = admin.count(body.scope(), selector);
        List<TaskSummary> preview = admin.preview(body.scope(), selector);
        return new DryRunResponse(count, preview);
    }

    /** Whether the payloads of the selected tasks decode, changing nothing. 409 if this node does not know the topic. */
    @PostMapping("/topics/{topic}/decode-check")
    public ResponseEntity<?> decodeCheck(
        @PathVariable String topic,
        @RequestBody DryRunRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        try {
            return ResponseEntity.ok(admin.checkDecode(body.scope(), VardeAdminRequests.toSelector(topic, body, 50)));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(Map.of("error", Objects.requireNonNullElse(e.getMessage(), "unknown_codec")));
        }
    }

    @GetMapping("/concurrency")
    public List<ConcurrencyOverride> concurrencies() {
        return admin.cluster().concurrencies();
    }

    @GetMapping("/concurrency/{topic}")
    public ResponseEntity<ConcurrencyOverride> concurrency(@PathVariable String topic) {
        return ResponseEntity.of(admin.topic(topic).concurrency());
    }

    @PutMapping("/concurrency/{topic}")
    public ConcurrencyOverride setConcurrency(@PathVariable String topic, @RequestBody ConcurrencyRequest body) {
        if (body == null) {
            throw new IllegalArgumentException("At least one of perNode, globalMax, or batchSize must be set");
        }
        ConcurrencyOverride.Spec spec = ConcurrencyOverride.Spec.builder()
            .perNode(body.perNode())
            .globalMax(body.globalMax())
            .batchSize(body.batchSize())
            .build();
        return caller().topic(topic).setConcurrency(spec);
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

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    private static int requireLimit(int limit, int max) {
        if (limit < 1 || limit > max) {
            throw new IllegalArgumentException("limit must be between 1 and " + max);
        }
        return limit;
    }

    /** The tasks with these ids, none if the list is empty, or those that match the filters if there is no list. */
    private TaskAdmin tasks(String topic, @Nullable List<@Nullable Long> taskIds, @Nullable SelectorFields filters) {
        return taskIds != null
            ? caller().topic(topic).tasks(VardeAdminRequests.toLongArray(taskIds))
            : caller().tasks(VardeAdminRequests.toSelector(topic, filters));
    }

    static final class PreconditionFailedException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        PreconditionFailedException(String message) {
            super(message);
        }
    }
}
