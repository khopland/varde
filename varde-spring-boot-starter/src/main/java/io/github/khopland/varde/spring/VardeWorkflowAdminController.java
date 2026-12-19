package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.StepDescriptor;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;

import org.jspecify.annotations.Nullable;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Spring MVC REST controller exposing {@link WorkflowAdmin}: run counts, run lists and a run's detail, journal, signals,
 * state and children, and the operator actions cancel, terminate, revive, retry, rerun and reset.
 *
 * <p>Registered automatically alongside {@link VardeAdminController} when {@code varde.admin.enabled=true} and
 * {@code varde-workflow} is active. Like the rest of the admin API it has no security of its own: protect
 * {@code ${varde.admin.path}} with Spring Security.
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}/flows")
public class VardeWorkflowAdminController {

    private final VardeWorkflows flows;
    private final Duration queryTimeout;

    /** Runs each query with the default {@code varde.admin.query-timeout}; the constructor Spring uses when it scans this class. */
    @Autowired
    public VardeWorkflowAdminController(VardeWorkflows flows) {
        this(flows, VardeAdminProperties.DEFAULT_QUERY_TIMEOUT);
    }

    /** @param queryTimeout timeout for each admin query; {@link Duration#ZERO} runs them without one */
    public VardeWorkflowAdminController(VardeWorkflows flows, Duration queryTimeout) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
    }

    private WorkflowAdmin admin() {
        WorkflowAdmin admin = flows.admin();
        return queryTimeout.isZero() ? admin : admin.withQueryTimeout(queryTimeout);
    }

    /** Names of the workflows registered on this application. */
    @GetMapping("/workflows")
    public List<String> workflows() {
        return admin().registeredWorkflows();
    }

    /** Static compiled step graph of {@code workflow}. */
    @GetMapping("/workflows/{workflow}/graph")
    public ResponseEntity<List<StepDescriptor>> graph(@PathVariable String workflow) {
        return ResponseEntity.of(admin().stepGraph(workflow));
    }

    /** Runs per status, for one workflow or all of them. */
    @GetMapping("/counts")
    public Map<RunStatus, Long> counts(@RequestParam(required = false) @Nullable String workflow) {
        return admin().statusCounts(workflow);
    }

    /** One page of runs, newest first, with the number of runs that match in all. */
    @GetMapping("/runs")
    public RunsPage runs(
        @RequestParam(required = false) @Nullable String workflow,
        @RequestParam(required = false) @Nullable List<RunStatus> status,
        @RequestParam(required = false) @Nullable String businessKey,
        @RequestParam(required = false) @Nullable String businessKeyPrefix,
        @RequestParam(required = false) @Nullable UUID parentRunId,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) @Nullable Instant createdAfter,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) @Nullable Instant createdBefore,
        @RequestParam(defaultValue = "50") int limit,
        @RequestParam(defaultValue = "0") int offset
    ) {
        WorkflowAdmin.RunQuery.Builder query = WorkflowAdmin.RunQuery.builder()
            .workflowName(workflow)
            .businessKey(businessKey)
            .businessKeyPrefix(businessKeyPrefix)
            .parentRunId(parentRunId)
            .createdAfter(createdAfter)
            .createdBefore(createdBefore)
            .limit(limit)
            .offset(offset);
        if (status != null && !status.isEmpty()) {
            query.status(status.toArray(RunStatus[]::new));
        }
        WorkflowAdmin.RunQuery built = query.build();
        WorkflowAdmin admin = admin();
        return new RunsPage(admin.runs(built), admin.countRuns(built));
    }

    @GetMapping("/runs/{runId}")
    public ResponseEntity<WorkflowAdmin.RunInfo> run(@PathVariable UUID runId) {
        return ResponseEntity.of(admin().run(runId));
    }

    /** The run's journal for {@code generation}, its current one when left out. */
    @GetMapping("/runs/{runId}/journal")
    public List<WorkflowAdmin.JournalEntry> journal(
        @PathVariable UUID runId,
        @RequestParam(required = false) @Nullable Integer generation,
        @RequestParam(defaultValue = "500") int limit
    ) {
        WorkflowAdmin admin = admin();
        if (generation != null) {
            return admin.journal(runId, generation, limit);
        }
        return admin.run(runId)
            .map(info -> admin.journal(runId, info.generation(), limit))
            .orElse(List.of());
    }

    @GetMapping("/runs/{runId}/signals")
    public List<WorkflowAdmin.SignalInfo> signals(@PathVariable UUID runId, @RequestParam(defaultValue = "100") int limit) {
        return admin().signals(runId, limit);
    }

    @GetMapping("/runs/{runId}/state")
    public List<WorkflowAdmin.StateEntry> state(@PathVariable UUID runId, @RequestParam(defaultValue = "100") int limit) {
        return admin().state(runId, limit);
    }

    @GetMapping("/runs/{runId}/children")
    public List<WorkflowAdmin.RunInfo> children(@PathVariable UUID runId, @RequestParam(defaultValue = "100") int limit) {
        return admin().children(runId, limit);
    }

    @PostMapping("/runs/{runId}/cancel")
    public ActionResult cancel(@PathVariable UUID runId, @RequestBody(required = false) @Nullable ReasonRequest body) {
        return new ActionResult("cancel", admin().cancel(runId, body != null ? body.reason() : null));
    }

    @PostMapping("/runs/{runId}/terminate")
    public ActionResult terminate(@PathVariable UUID runId, @RequestBody(required = false) @Nullable ReasonRequest body) {
        return new ActionResult("terminate", admin().terminate(runId, body != null ? body.reason() : null));
    }

    @PostMapping("/runs/{runId}/revive")
    public ActionResult revive(@PathVariable UUID runId) {
        return new ActionResult("revive", admin().revive(runId));
    }

    @PostMapping("/runs/{runId}/retry")
    public ActionResult retry(@PathVariable UUID runId) {
        return new ActionResult("retry", admin().retryFromFailure(runId));
    }

    @PostMapping("/runs/{runId}/rerun")
    public ActionResult rerun(@PathVariable UUID runId) {
        return new ActionResult("rerun", admin().rerunFromStart(runId));
    }

    @PostMapping("/runs/{runId}/reset")
    public ActionResult reset(@PathVariable UUID runId, @RequestBody ResetRequest body) {
        String stepPath = body.stepPath();
        if (stepPath == null || stepPath.isBlank()) {
            throw new IllegalArgumentException("stepPath is required");
        }
        return new ActionResult("reset", admin().resetToStep(runId, stepPath));
    }

    @ExceptionHandler({IllegalArgumentException.class, UnsupportedOperationException.class})
    public ResponseEntity<Map<String, String>> handleBadRequest(RuntimeException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    /** A run the action does not apply to, such as a rerun whose business key another run took meanwhile. */
    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, String>> handleConflict(IllegalStateException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Conflict";
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", message));
    }

    /** A page of {@link #runs} and the number of runs matching the filters in all. */
    public record RunsPage(List<WorkflowAdmin.RunInfo> runs, long total) {}

    /** Optional body of cancel and terminate. */
    public record ReasonRequest(@Nullable String reason) {}

    /** Body of reset: {@code stepPath} and later steps are removed and re-executed. */
    public record ResetRequest(@Nullable String stepPath) {}

    /** Whether {@code action} changed the run; false when the run is missing or in a state it does not apply to. */
    public record ActionResult(String action, boolean applied) {}
}
