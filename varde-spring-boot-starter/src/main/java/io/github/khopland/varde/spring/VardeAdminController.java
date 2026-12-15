package io.github.khopland.varde.spring;

import java.security.Principal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;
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

    @GetMapping("/topics/{topic}/active")
    public List<VardeAdmin.ActiveTaskInfo> activeTasks(
        @PathVariable String topic,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.activeTasks(topic, limit);
    }

    @PostMapping("/topics/{topic}/pause")
    public Map<String, Boolean> pause(@PathVariable String topic, @Nullable Principal principal) {
        return Map.of("paused", adminFor(principal).pause(topic));
    }

    @PostMapping("/topics/{topic}/resume")
    public Map<String, Boolean> resume(@PathVariable String topic, @Nullable Principal principal) {
        return Map.of("resumed", adminFor(principal).resume(topic));
    }

    @PostMapping("/topics/{topic}/dead-letters/revive")
    public Map<String, Integer> reviveDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body,
        @Nullable Principal principal
    ) {
        VardeAdmin scoped = adminFor(principal);
        int revived = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? scoped.reviveDeadLetters(toLongArray(body.taskIds()))
            : scoped.reviveDeadLetters(toSelector(topic, body));
        return Map.of("revived", revived);
    }

    @PostMapping("/topics/{topic}/dead-letters/discard")
    public Map<String, Integer> discardDeadLetters(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body,
        @Nullable Principal principal
    ) {
        VardeAdmin scoped = adminFor(principal);
        int discarded = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? scoped.discardDeadLetters(toLongArray(body.taskIds()))
            : scoped.discardDeadLetters(toSelector(topic, body));
        return Map.of("discarded", discarded);
    }

    @PostMapping("/topics/{topic}/cancel")
    public Map<String, Integer> cancel(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body,
        @Nullable Principal principal
    ) {
        VardeAdmin scoped = adminFor(principal);
        int cancelled = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? scoped.cancel(toLongArray(body.taskIds()))
            : scoped.cancel(toSelector(topic, body));
        return Map.of("cancelled", cancelled);
    }

    @PostMapping("/topics/{topic}/run-now")
    public Map<String, Integer> runNow(
        @PathVariable String topic,
        @RequestBody(required = false) @Nullable BulkActionRequest body,
        @Nullable Principal principal
    ) {
        VardeAdmin scoped = adminFor(principal);
        int promoted = (body != null && body.taskIds() != null && !body.taskIds().isEmpty())
            ? scoped.runNow(toLongArray(body.taskIds()))
            : scoped.runNow(toSelector(topic, body));
        return Map.of("promoted", promoted);
    }

    @PostMapping("/topics/{topic}/reschedule")
    public Map<String, Integer> reschedule(
        @PathVariable String topic,
        @RequestBody RescheduleRequest body,
        @Nullable Principal principal
    ) {
        Objects.requireNonNull(body.runAt(), "runAt");
        VardeAdmin.Selector selector = VardeAdmin.Selector.builder(topic)
            .identifier(body.identifier())
            .limit(body.limit() != null ? body.limit() : 100)
            .build();
        return Map.of("rescheduled", adminFor(principal).reschedule(selector, body.runAt()));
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

    @PostMapping("/topics/{topic}/dry-run")
    public DryRunResponse dryRun(
        @PathVariable String topic,
        @RequestBody DryRunRequest body
    ) {
        if (body == null || body.scope() == null) {
            throw new IllegalArgumentException("scope is required (QUEUE, DEAD_LETTER, or OUTCOME)");
        }
        VardeAdmin.Selector.Builder b = VardeAdmin.Selector.builder(topic)
            .limit(body.limit() != null ? body.limit() : 50);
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
        VardeAdmin.Selector selector = b.build();
        long count = admin.count(body.scope(), selector);
        List<VardeAdmin.TaskSummary> preview = admin.preview(body.scope(), selector);
        return new DryRunResponse(count, preview);
    }

    @GetMapping("/rate-limits")
    public List<VardeAdmin.RateLimitOverride> rateLimits() {
        return admin.rateLimits();
    }

    @PutMapping("/rate-limits/{topic}")
    public VardeAdmin.RateLimitOverride setRateLimit(
        @PathVariable String topic,
        @RequestBody RateLimitRequest body,
        @Nullable Principal principal
    ) {
        if (body == null || body.per() == null) {
            throw new IllegalArgumentException("per is required");
        }
        int burst = body.burst() != null ? body.burst() : body.permits();
        return adminFor(principal).setRateLimit(topic, body.permits(), body.per(), burst);
    }

    @DeleteMapping("/rate-limits/{topic}")
    public Map<String, Boolean> clearRateLimit(@PathVariable String topic, @Nullable Principal principal) {
        return Map.of("cleared", adminFor(principal).clearRateLimit(topic));
    }

    private VardeAdmin adminFor(@Nullable Principal principal) {
        return principal != null ? admin.withActor(principal.getName()) : admin;
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    private static long[] toLongArray(List<Long> ids) {
        long[] out = new long[ids.size()];
        for (int i = 0; i < ids.size(); i++) {
            out[i] = ids.get(i);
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
        }
        return b.build();
    }

    public record BulkActionRequest(
        @Nullable List<Long> taskIds,
        @Nullable String identifier,
        @Nullable String errorContains,
        @Nullable Integer limit
    ) {}

    public record RescheduleRequest(
        Instant runAt,
        @Nullable String identifier,
        @Nullable Integer limit
    ) {}

    public record RateLimitRequest(
        int permits,
        @Nullable Duration per,
        @Nullable Integer burst
    ) {}

    public record DryRunRequest(
        VardeAdmin.@Nullable SelectorScope scope,
        @Nullable String identifier,
        VardeAdmin.@Nullable QueueState state,
        @Nullable String errorContains,
        VardeAdmin.@Nullable Outcome outcome,
        @Nullable Integer limit
    ) {}

    public record DryRunResponse(
        long count,
        List<VardeAdmin.TaskSummary> preview
    ) {}
}
