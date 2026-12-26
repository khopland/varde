package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.EnumSet;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.workflow.WorkflowAdmin;
import io.github.khopland.varde.workflow.RunStatus;
import io.github.khopland.varde.workflow.VardeWorkflows;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Spring Boot Actuator {@link AbstractHealthIndicator} reporting {@link VardeWorkflows} run counts per status.
 *
 * <p>Reports {@code DOWN} while any run is {@link RunStatus#STUCK} or {@link RunStatus#COMPENSATION_FAILED}, with a
 * few of those runs, because such a run makes no progress until an operator deploys a fix and revives it.
 */
public final class VardeWorkflowHealthIndicator extends AbstractHealthIndicator {

    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(5);
    private static final int SAMPLE_RUNS = 10;
    private static final EnumSet<RunStatus> NEEDS_OPERATOR = EnumSet.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);

    private final VardeWorkflows flows;

    public VardeWorkflowHealthIndicator(VardeWorkflows flows) {
        super("Varde flows health check failed");
        this.flows = Objects.requireNonNull(flows, "flows");
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        WorkflowAdmin admin = flows.admin().withQueryTimeout(QUERY_TIMEOUT);
        Map<RunStatus, Long> counts = new EnumMap<>(RunStatus.class);
        try {
            admin.statusCounts().values().forEach(workflow -> workflow.forEach((status, n) -> counts.merge(status, n, Long::sum)));
        } catch (IllegalStateException notStarted) {
            // The engine has not started the flows yet (or has stopped them)
            builder.unknown().withDetail("running", false);
            return;
        }
        Map<String, Long> byStatus = new LinkedHashMap<>();
        long needsOperator = 0;
        for (RunStatus status : RunStatus.values()) {
            long n = counts.getOrDefault(status, 0L);
            if (n > 0) {
                byStatus.put(status.name(), n);
            }
            if (NEEDS_OPERATOR.contains(status)) {
                needsOperator += n;
            }
        }
        builder.withDetail("running", true)
            .withDetail("workflows", admin.registeredWorkflows())
            .withDetail("runs", byStatus);
        if (needsOperator == 0) {
            builder.up();
            return;
        }
        List<Map<String, Object>> sample = admin.runs(WorkflowAdmin.RunQuery.all().statuses(NEEDS_OPERATOR).page(SAMPLE_RUNS, 0))
            .stream()
            .map(VardeWorkflowHealthIndicator::describe)
            .toList();
        builder.down().withDetail("needsOperator", needsOperator).withDetail("stuckRuns", sample);
    }

    private static Map<String, Object> describe(WorkflowAdmin.RunInfo run) {
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("runId", run.id().toString());
        info.put("workflow", run.workflowName());
        info.put("businessKey", run.businessKey());
        info.put("status", run.status().name());
        if (run.error() != null) {
            info.put("error", run.error().toString());
            if (run.error().diagnostic() != null) {
                info.put("diagnostic", run.error().diagnostic());
            }
        }
        info.put("updatedAt", run.updatedAt().toString());
        return info;
    }
}
