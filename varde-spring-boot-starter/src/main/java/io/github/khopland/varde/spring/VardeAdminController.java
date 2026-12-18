package io.github.khopland.varde.spring;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;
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

    public VardeAdminController(Varde varde) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.admin = varde.admin();
    }

    @GetMapping("/health")
    public VardeHealth health() {
        return varde.health();
    }

    @GetMapping("/topics")
    public List<VardeAdmin.TopicInfo> topics() {
        return admin.topics();
    }

    @GetMapping("/topics/{topic}/stats")
    public VardeAdmin.TopicStats stats(@PathVariable String topic) {
        return admin.stats(topic);
    }

    @GetMapping("/topics/{topic}/dead-letters")
    public List<VardeAdmin.DeadLetterTask> deadLetters(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.deadLetters(topic, afterTaskId, limit);
    }

    @GetMapping("/topics/{topic}/suspended")
    public List<VardeAdmin.QueuedTask> suspendedTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "0") long afterTaskId,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.suspendedTasks(topic, afterTaskId, limit);
    }

    @GetMapping("/topics/{topic}/active")
    public List<VardeAdmin.ActiveTaskInfo> activeTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.activeTasks(topic, limit);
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
        return Map.of("taskIds", admin.pushRaw(topic, tasks));
    }

    @PostMapping("/topics/{topic}/pause")
    public Map<String, Boolean> pause(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable PauseRequest body
    ) {
        boolean paused = body != null
            ? admin.pause(topic, body.reason(), body.pausedBy())
            : admin.pause(topic);
        return Map.of("paused", paused);
    }

    @PostMapping("/topics/{topic}/resume")
    public Map<String, Boolean> resume(@PathVariable String topic) {
        return Map.of("resumed", admin.resume(topic));
    }

    @PostMapping("/topics/{topic}/dead-letters/revive")
    public Map<String, Integer> reviveDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int revived = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.reviveDeadLetters(topic, toLongArray(body.taskIds()))
            : admin.reviveDeadLetters(toSelector(topic, body));
        return Map.of("revived", revived);
    }

    @PostMapping("/topics/{topic}/dead-letters/discard")
    public Map<String, Integer> discardDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable DiscardDeadLettersRequest body
    ) {
        String reason = body != null ? body.reason() : null;
        String discardedBy = body != null ? body.discardedBy() : null;
        int discarded = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.discardDeadLetters(topic, reason, discardedBy, toLongArray(body.taskIds()))
            : admin.discardDeadLetters(toSelector(topic, body), reason, discardedBy);
        return Map.of("discarded", discarded);
    }

    @PostMapping("/topics/{topic}/suspend")
    public Map<String, Integer> suspend(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable SuspendRequest body
    ) {
        String reason = body != null ? body.reason() : null;
        int suspended = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.suspend(topic, reason, toLongArray(body.taskIds()))
            : admin.suspend(toSelector(topic, body), reason);
        return Map.of("suspended", suspended);
    }

    @PostMapping("/topics/{topic}/suspended/resume")
    public Map<String, Integer> resumeSuspended(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int resumed = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.resumeSuspended(topic, toLongArray(body.taskIds()))
            : admin.resumeSuspended(toSelector(topic, body));
        return Map.of("resumed", resumed);
    }

    @PostMapping("/topics/{topic}/cancel")
    public Map<String, Integer> cancel(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int cancelled = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.cancel(topic, toLongArray(body.taskIds()))
            : admin.cancel(toSelector(topic, body));
        return Map.of("cancelled", cancelled);
    }

    @PostMapping("/topics/{topic}/run-now")
    public Map<String, Integer> runNow(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body
    ) {
        int promoted = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? admin.runNow(topic, toLongArray(body.taskIds()))
            : admin.runNow(toSelector(topic, body));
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
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .identifier(body.identifier())
            .limit(body.limit() != null ? body.limit() : 100);
        if (body.headers() != null && !body.headers().isEmpty()) {
            b.headers(body.headers());
        }
        return Map.of("rescheduled", admin.reschedule(b.build(), body.runAt()));
    }

    @GetMapping("/nodes")
    public List<VardeAdmin.NodeInfo> nodes() {
        return admin.nodes();
    }

    @GetMapping("/snapshots")
    public List<VardeAdmin.TopicQueueSnapshot> snapshots() {
        return admin.queueSnapshots();
    }

    @GetMapping("/tasks/{taskId}")
    public ResponseEntity<VardeAdmin.TaskSummary> task(@PathVariable long taskId) {
        return admin.find(taskId)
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
        return admin.query(body.scope(), toQuerySelector(topic, body), Boolean.TRUE.equals(body.descending()));
    }

    @PostMapping("/topics/{topic}/dry-run")
    public DryRunResponse dryRun(
        @PathVariable String topic,
        @RequestBody DryRunRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        VardeAdmin.Selector selector = toDryRunSelector(topic, body);
        long count = admin.count(body.scope(), selector);
        List<VardeAdmin.TaskSummary> preview = admin.preview(body.scope(), selector);
        return new DryRunResponse(count, preview);
    }

    @GetMapping("/rate-limits")
    public List<VardeAdmin.RateLimitOverride> rateLimits() {
        return admin.rateLimits();
    }

    @GetMapping("/rate-limits/{topic}")
    public ResponseEntity<VardeAdmin.RateLimitOverride> rateLimit(
        @PathVariable String topic,
        @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) @Nullable String ifNoneMatch
    ) {
        Optional<VardeAdmin.RateLimitOverride> found = admin.rateLimit(topic);
        if (found.isEmpty()) {
            return ResponseEntity.notFound().build();
        }
        VardeAdmin.RateLimitOverride override = found.get();
        String etag = formatEtag(override.revision());
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            ParsedIfHeader parsed = parseIfHeader(ifNoneMatch, HttpHeaders.IF_NONE_MATCH);
            if (parsed.matchesWeak(override.revision())) {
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
            expectedRevision = resolveIfMatchRevision(topic, ifMatchHeader, expectedRevision);
        } else if (ifNoneMatchHeader != null) {
            expectedRevision = resolveIfNoneMatchForWrite(topic, ifNoneMatchHeader, expectedRevision);
        }
        int burst = body.burst() != null ? body.burst() : body.permits();
        try {
            VardeAdmin.RateLimitOverride saved = admin.setRateLimit(
                topic, body.permits(), body.per(), burst, body.updatedBy(), expectedRevision);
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
            ? resolveIfMatchRevision(topic, ifMatchHeader, expectedRevision)
            : expectedRevision;
        try {
            boolean cleared = admin.clearRateLimit(topic, effectiveRevision);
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

    private static VardeAdmin.Selector toSelector(String topic, @Nullable BulkActionRequest body) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .limit(body != null && body.limit() != null ? body.limit() : 100);
        if (body != null) {
            if (body.identifier() != null) {
                b.identifier(body.identifier());
            }
            if (body.errorContains() != null) {
                b.errorContains(body.errorContains());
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
        }
        return b.build();
    }

    private static VardeAdmin.Selector toSelector(String topic, @Nullable DiscardDeadLettersRequest body) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .limit(body != null && body.limit() != null ? body.limit() : 100);
        if (body != null) {
            if (body.identifier() != null) {
                b.identifier(body.identifier());
            }
            if (body.errorContains() != null) {
                b.errorContains(body.errorContains());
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
        }
        return b.build();
    }

    private static VardeAdmin.Selector toSelector(String topic, @Nullable SuspendRequest body) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .limit(body != null && body.limit() != null ? body.limit() : 100);
        if (body != null) {
            if (body.identifier() != null) {
                b.identifier(body.identifier());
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
        }
        return b.build();
    }

    private static VardeAdmin.Selector toDryRunSelector(String topic, DryRunRequest body) {
        return buildSelector(topic, body.identifier(), body.state(), body.errorContains(), body.outcome(),
            body.headers(), body.createdAfter(), body.createdBefore(), body.deadAfter(), body.deadBefore(),
            body.completedAfter(), body.completedBefore(), body.afterTaskId(), body.beforeTaskId(),
            body.limit() != null ? body.limit() : 50);
    }

    private static VardeAdmin.Selector toQuerySelector(String topic, QueryRequest body) {
        return buildSelector(topic, body.identifier(), body.state(), body.errorContains(), body.outcome(),
            body.headers(), body.createdAfter(), body.createdBefore(), body.deadAfter(), body.deadBefore(),
            body.completedAfter(), body.completedBefore(), body.afterTaskId(), body.beforeTaskId(),
            body.limit() != null ? body.limit() : 50);
    }

    private static VardeAdmin.Selector buildSelector(
        String topic,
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
        int limit
    ) {
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic).limit(limit);
        if (identifier != null) {
            b.identifier(identifier);
        }
        if (state != null) {
            b.state(state);
        }
        if (errorContains != null) {
            b.errorContains(errorContains);
        }
        if (outcome != null) {
            b.outcome(outcome);
        }
        if (headers != null && !headers.isEmpty()) {
            b.headers(headers);
        }
        if (createdAfter != null) {
            b.createdAfter(createdAfter);
        }
        if (createdBefore != null) {
            b.createdBefore(createdBefore);
        }
        if (deadAfter != null) {
            b.deadAfter(deadAfter);
        }
        if (deadBefore != null) {
            b.deadBefore(deadBefore);
        }
        if (completedAfter != null || completedBefore != null) {
            b.completedBetween(completedAfter, completedBefore);
        }
        if (afterTaskId != null && afterTaskId > 0) {
            b.afterTaskId(afterTaskId);
        }
        if (beforeTaskId != null && beforeTaskId > 0) {
            b.beforeTaskId(beforeTaskId);
        }
        return b.build();
    }

    private static String formatEtag(long revision) {
        return "\"" + revision + "\"";
    }

    private Long resolveIfMatchRevision(String topic, String header, @Nullable Long expectedRevision) {
        ParsedIfHeader parsed = parseIfHeader(header, HttpHeaders.IF_MATCH);
        if (parsed.wildcard()) {
            if (expectedRevision != null && expectedRevision == 0L) {
                throw new IllegalArgumentException("If-Match: * conflicts with expectedRevision=0");
            }
            if (expectedRevision != null) {
                return expectedRevision;
            }
            return admin.rateLimit(topic)
                .map(VardeAdmin.RateLimitOverride::revision)
                .orElseThrow(() -> new PreconditionFailedException(
                    "No rate limit override exists for topic '" + topic + "'"));
        }
        Set<Long> strongRevisions = parsed.strongPositiveRevisions();
        if (strongRevisions.isEmpty()) {
            throw new PreconditionFailedException("If-Match header does not match any valid rate limit revision");
        }
        if (strongRevisions.size() == 1) {
            long rev = strongRevisions.iterator().next();
            if (expectedRevision != null && !expectedRevision.equals(rev)) {
                throw new IllegalArgumentException("If-Match header conflicts with expectedRevision");
            }
            return rev;
        }
        if (expectedRevision != null && !strongRevisions.contains(expectedRevision)) {
            throw new IllegalArgumentException("If-Match header conflicts with expectedRevision");
        }
        Optional<VardeAdmin.RateLimitOverride> current = admin.rateLimit(topic);
        if (current.isEmpty() || !strongRevisions.contains(current.get().revision())) {
            throw new PreconditionFailedException("Rate limit revision does not match If-Match header");
        }
        long currentRev = current.get().revision();
        if (expectedRevision != null && !expectedRevision.equals(currentRev)) {
            throw new PreconditionFailedException("Rate limit revision does not match expectedRevision");
        }
        return currentRev;
    }

    private @Nullable Long resolveIfNoneMatchForWrite(String topic, String header, @Nullable Long expectedRevision) {
        ParsedIfHeader parsed = parseIfHeader(header, HttpHeaders.IF_NONE_MATCH);
        if (parsed.wildcard()) {
            if (expectedRevision != null && expectedRevision != 0L) {
                throw new IllegalArgumentException("If-None-Match: * conflicts with expectedRevision=" + expectedRevision);
            }
            return 0L;
        }
        Optional<VardeAdmin.RateLimitOverride> current = admin.rateLimit(topic);
        if (current.isPresent() && parsed.matchesWeak(current.get().revision())) {
            throw new PreconditionFailedException(
                "Rate limit revision " + current.get().revision() + " matched If-None-Match");
        }
        return expectedRevision;
    }

    private static ParsedIfHeader parseIfHeader(String raw, String headerName) {
        String trimmed = raw.trim();
        if (trimmed.equals("*")) {
            return new ParsedIfHeader(true, List.of());
        }
        List<EntityTag> tags = new ArrayList<>();
        int i = 0;
        int len = trimmed.length();
        while (i < len) {
            while (i < len && (trimmed.charAt(i) == ' ' || trimmed.charAt(i) == '\t')) {
                i++;
            }
            if (i >= len) {
                throw new IllegalArgumentException("Invalid " + headerName + " header");
            }
            boolean weak = false;
            if (trimmed.startsWith("W/", i)) {
                weak = true;
                i += 2;
            }
            if (i >= len || trimmed.charAt(i) != '"') {
                throw new IllegalArgumentException("Invalid " + headerName + " header: expected quoted entity-tag");
            }
            int close = trimmed.indexOf('"', i + 1);
            if (close < 0) {
                throw new IllegalArgumentException("Invalid " + headerName + " header: unterminated entity-tag");
            }
            String value = trimmed.substring(i + 1, close);
            tags.add(new EntityTag(weak, value));
            i = close + 1;
            while (i < len && (trimmed.charAt(i) == ' ' || trimmed.charAt(i) == '\t')) {
                i++;
            }
            if (i < len) {
                if (trimmed.charAt(i) != ',') {
                    throw new IllegalArgumentException("Invalid " + headerName + " header: expected ',' between entity-tags");
                }
                i++;
                if (i >= len) {
                    throw new IllegalArgumentException("Invalid " + headerName + " header: trailing ','");
                }
            }
        }
        if (tags.isEmpty()) {
            throw new IllegalArgumentException("Invalid " + headerName + " header");
        }
        return new ParsedIfHeader(false, tags);
    }

    private record EntityTag(boolean weak, String value) {
        @Nullable Long strongPositiveRevision() {
            if (weak || value.isEmpty()) {
                return null;
            }
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (c < '0' || c > '9') {
                    return null;
                }
            }
            try {
                long rev = Long.parseLong(value);
                return rev >= 1 ? rev : null;
            } catch (NumberFormatException e) {
                return null;
            }
        }
    }

    private record ParsedIfHeader(boolean wildcard, List<EntityTag> tags) {
        boolean matchesWeak(long revision) {
            if (wildcard) {
                return true;
            }
            String rev = Long.toString(revision);
            for (EntityTag tag : tags) {
                if (tag.value().equals(rev)) {
                    return true;
                }
            }
            return false;
        }

        Set<Long> strongPositiveRevisions() {
            Set<Long> out = new LinkedHashSet<>();
            for (EntityTag tag : tags) {
                Long rev = tag.strongPositiveRevision();
                if (rev != null) {
                    out.add(rev);
                }
            }
            return out;
        }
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
    ) {}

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
    ) {}

    public record BulkActionRequest(
        @Nullable List<@Nullable Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable Integer limit,
        @Nullable Map<String, String> headers,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore
    ) {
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
        @Nullable Map<String, String> headers
    ) {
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
    ) {}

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
    ) {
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
