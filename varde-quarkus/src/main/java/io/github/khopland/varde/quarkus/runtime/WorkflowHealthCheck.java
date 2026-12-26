package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;

import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowAdmin;

import io.smallrye.health.api.Wellness;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;

/**
 * Down while a run needs an operator. That is no reason to send this node no requests, or to restart it, so it is a wellness
 * check.
 */
@Wellness
@Singleton
public final class WorkflowHealthCheck implements HealthCheck {
    private static final EnumSet<RunStatus> NEEDS_OPERATOR = EnumSet.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);
    private static final int SAMPLE = 10;

    private final VardeWorkflows workflows;

    WorkflowHealthCheck(VardeWorkflows workflows) {
        this.workflows = workflows;
    }

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder answer = HealthCheckResponse.named("Varde workflows").up();
        WorkflowAdmin admin = workflows.admin().withQueryTimeout(Duration.ofSeconds(5));
        Map<RunStatus, Long> counts = new EnumMap<>(RunStatus.class);
        try {
            admin.statusCounts().values().forEach(workflow -> workflow.forEach((status, n) -> counts.merge(status, n, Long::sum)));
        } catch (IllegalStateException _) {
            return answer.withData("running", false).build(); // not started yet, or stopped
        }
        answer.withData("running", true);
        counts.forEach((status, n) -> answer.withData("runs." + status, n));
        if (counts.keySet().stream().noneMatch(NEEDS_OPERATOR::contains)) {
            return answer.build();
        }
        admin.runs(WorkflowAdmin.RunQuery.all().statuses(NEEDS_OPERATOR).page(SAMPLE, 0)).forEach(run ->
            answer.withData("stuck." + run.id(), run.workflowName() + " " + run.businessKey() + ": "
                + (run.error() != null ? run.error() : run.status())));
        return answer.down().build();
    }
}
