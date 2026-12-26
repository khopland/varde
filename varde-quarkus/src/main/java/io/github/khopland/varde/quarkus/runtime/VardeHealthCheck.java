package io.github.khopland.varde.quarkus.runtime;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;

import jakarta.inject.Singleton;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.eclipse.microprofile.health.Readiness;

/** Whether this node is alive. A degraded node is up, and says why. */
@Readiness
@Singleton
public final class VardeHealthCheck implements HealthCheck {
    private final Varde varde;

    VardeHealthCheck(Varde varde) {
        this.varde = varde;
    }

    @Override
    public HealthCheckResponse call() {
        VardeHealth health = varde.health();
        HealthCheckResponseBuilder answer = HealthCheckResponse.named("Varde")
            .status(health.status() != VardeHealth.Status.DOWN)
            .withData("degraded", health.status() == VardeHealth.Status.DEGRADED)
            .withData("nodeId", health.nodeId())
            .withData("running", health.running())
            .withData("fenced", health.fenced())
            .withData("lastHeartbeatOk", health.lastHeartbeatOk());
        if (health.producerOnly()) {
            answer.withData("producerOnly", true);
        }
        if (health.lastHeartbeatAt() != null) {
            answer.withData("lastHeartbeatAt", health.lastHeartbeatAt().toString());
        }
        if (!health.topicConfigDrifts().isEmpty()) {
            answer.withData("topicConfigDrifts", String.valueOf(health.topicConfigDrifts()));
        }
        if (!health.topicIssues().isEmpty()) {
            answer.withData("topicIssues", String.valueOf(health.topicIssues()));
        }
        if (!health.diagnostics().isEmpty()) {
            answer.withData("diagnostics", String.valueOf(health.diagnostics()));
        }
        health.extensionDiagnostics().forEach((name, state) -> answer.withData("extensions." + name, String.valueOf(state)));
        return answer.build();
    }
}
