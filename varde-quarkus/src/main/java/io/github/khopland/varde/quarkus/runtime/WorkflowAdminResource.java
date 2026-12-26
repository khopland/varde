package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;

import jakarta.inject.Singleton;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.jspecify.annotations.Nullable;

/** {@link WorkflowAdmin} over HTTP: run counts, runs with their journal, signals and state, and what an operator can do. */
@Singleton
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
@AdminErrors.Answered
public class WorkflowAdminResource implements AdminErrors.Refusing {
    private final VardeWorkflows flows;
    private final Duration queryTimeout;

    WorkflowAdminResource(VardeWorkflows flows, VardeConfig config) {
        this.flows = flows;
        this.queryTimeout = config.admin().queryTimeout();
    }

    private WorkflowAdmin admin() {
        WorkflowAdmin admin = flows.admin();
        return queryTimeout.isZero() ? admin : admin.withQueryTimeout(queryTimeout);
    }

    /** Names of the workflows registered on this application. */
    @GET
    @Path("/workflows")
    public List<String> workflows() {
        return admin().registeredWorkflows();
    }

    /** Static compiled step graph of {@code workflow}. */
    @GET
    @Path("/workflows/{workflow}/graph")
    public Response graph(@PathParam("workflow") String workflow) {
        return found(admin().stepGraph(workflow));
    }

    /** Runs per workflow and status. */
    @GET
    @Path("/counts")
    public Map<String, Map<RunStatus, Long>> counts() {
        return admin().statusCounts();
    }

    /** One page of runs, newest first, with the number of runs that match in all. */
    @GET
    @Path("/runs")
    public RunsPage runs(
        @QueryParam("workflow") @Nullable String workflow,
        @QueryParam("status") List<RunStatus> status,
        @QueryParam("businessKey") @Nullable String businessKey,
        @QueryParam("businessKeyPrefix") @Nullable String businessKeyPrefix,
        @QueryParam("parentRunId") @Nullable UUID parentRunId,
        @QueryParam("createdAfter") @Nullable Instant createdAfter,
        @QueryParam("createdBefore") @Nullable Instant createdBefore,
        @QueryParam("limit") @DefaultValue("50") int limit,
        @QueryParam("offset") @DefaultValue("0") int offset
    ) {
        WorkflowAdmin.RunQuery query = WorkflowAdmin.RunQuery.all()
            .workflowName(workflow)
            .businessKey(businessKey)
            .businessKeyPrefix(businessKeyPrefix)
            .parentRunId(parentRunId)
            .created(createdAfter, createdBefore)
            .statuses(status)
            .page(limit, offset);
        WorkflowAdmin admin = admin();
        return new RunsPage(admin.runs(query), admin.countRuns(query));
    }

    @GET
    @Path("/runs/{runId}")
    public Response run(@PathParam("runId") UUID runId) {
        return found(admin().run(runId));
    }

    /** What the run has done since it last started from the beginning. */
    @GET
    @Path("/runs/{runId}/journal")
    public List<WorkflowAdmin.JournalEntry> journal(@PathParam("runId") UUID runId) {
        return admin().details(runId).map(WorkflowAdmin.RunDetails::journal).orElse(List.of());
    }

    @GET
    @Path("/runs/{runId}/signals")
    public List<WorkflowAdmin.SignalInfo> signals(@PathParam("runId") UUID runId) {
        return admin().details(runId).map(WorkflowAdmin.RunDetails::signals).orElse(List.of());
    }

    @GET
    @Path("/runs/{runId}/state")
    public List<WorkflowAdmin.StateEntry> state(@PathParam("runId") UUID runId) {
        return admin().details(runId).map(WorkflowAdmin.RunDetails::state).orElse(List.of());
    }

    @GET
    @Path("/runs/{runId}/children")
    public List<WorkflowAdmin.RunInfo> children(@PathParam("runId") UUID runId) {
        return admin().children(runId);
    }

    @POST
    @Path("/runs/{runId}/cancel")
    public ActionResult cancel(@PathParam("runId") UUID runId, @Nullable ReasonRequest body) {
        return new ActionResult("cancel", admin().cancel(runId, body != null ? body.reason() : null));
    }

    @POST
    @Path("/runs/{runId}/terminate")
    public ActionResult terminate(@PathParam("runId") UUID runId, @Nullable ReasonRequest body) {
        return new ActionResult("terminate", admin().terminate(runId, body != null ? body.reason() : null));
    }

    @POST
    @Path("/runs/{runId}/revive")
    public ActionResult revive(@PathParam("runId") UUID runId) {
        return new ActionResult("revive", admin().revive(runId));
    }

    @POST
    @Path("/runs/{runId}/retry")
    public ActionResult retry(@PathParam("runId") UUID runId) {
        return new ActionResult("retry", admin().retryFromFailure(runId));
    }

    @POST
    @Path("/runs/{runId}/rerun")
    public ActionResult rerun(@PathParam("runId") UUID runId) {
        return new ActionResult("rerun", admin().rerunFromStart(runId));
    }

    @POST
    @Path("/runs/{runId}/reset")
    public ActionResult reset(@PathParam("runId") UUID runId, ResetRequest body) {
        String stepPath = body.stepPath();
        if (stepPath == null || stepPath.isBlank()) {
            throw new IllegalArgumentException("stepPath is required");
        }
        return new ActionResult("reset", admin().resetToStep(runId, stepPath));
    }

    /** 409 for an action that does not apply to the run, such as a rerun whose business key another run took meanwhile. */
    @Override
    public int status(RuntimeException e) {
        return e instanceof IllegalStateException ? 409
            : e instanceof IllegalArgumentException || e instanceof UnsupportedOperationException ? 400 : 0;
    }

    private static Response found(Optional<?> value) {
        return value.map(Response::ok).orElseGet(() -> Response.status(404)).build();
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
