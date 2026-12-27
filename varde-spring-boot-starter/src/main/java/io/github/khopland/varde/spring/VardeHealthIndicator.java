package io.github.khopland.varde.spring;

import java.util.Objects;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Spring Boot 4 Actuator health indicator that reports what {@link Varde#health()} says of this node: whether it
 * runs, holds its lease, and has the topic settings that the database has.
 */
public final class VardeHealthIndicator extends AbstractHealthIndicator {

    private final Varde varde;

    public VardeHealthIndicator(Varde varde) {
        super("Varde health check failed");
        this.varde = Objects.requireNonNull(varde, "varde");
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        VardeHealth h = varde.health();
        // M11: Use standard UP/DOWN statuses so SimpleStatusAggregator never lets an unknown
        // custom status code outrank DOWN; surface degraded state explicitly in details.
        switch (h.status()) {
            case UP -> builder.up().withDetail("degraded", false);
            case DEGRADED -> builder.up().withDetail("degraded", true);
            case DOWN -> builder.down().withDetail("degraded", false);
        }
        builder.withDetail("nodeId", h.nodeId());
        if (h.producerOnly()) {
            builder.withDetail("producerOnly", true);
        }
        builder.withDetail("running", h.running());
        builder.withDetail("fenced", h.fenced());
        builder.withDetail("lastHeartbeatOk", h.lastHeartbeatOk());
        if (h.lastHeartbeatAt() != null) {
            builder.withDetail("lastHeartbeatAt", h.lastHeartbeatAt().toString());
        }
        if (!h.topicConfigDrifts().isEmpty()) {
            builder.withDetail("topicConfigDrifts", h.topicConfigDrifts());
        }
        if (!h.topicIssues().isEmpty()) {
            builder.withDetail("topicIssues", h.topicIssues());
        }
        if (!h.diagnostics().isEmpty()) {
            builder.withDetail("diagnostics", h.diagnostics());
        }
        if (!h.extensionDiagnostics().isEmpty()) {
            builder.withDetail("extensions", h.extensionDiagnostics());
        }
    }
}
