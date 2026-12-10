package io.github.khopland.varde.spring;

import java.util.Objects;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Spring Boot 4 Actuator health indicator reporting Varde node liveness, fencing,
 * upcoming partition readiness, and rolling-deploy topic configuration drift.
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
        switch (h.status()) {
            case UP -> builder.up();
            case DEGRADED -> builder.status("DEGRADED");
            case DOWN -> builder.down();
        }
        builder.withDetail("nodeId", h.nodeId());
        builder.withDetail("running", h.running());
        builder.withDetail("fenced", h.fenced());
        builder.withDetail("lastHeartbeatOk", h.lastHeartbeatOk());
        if (h.lastHeartbeatAt() != null) {
            builder.withDetail("lastHeartbeatAt", h.lastHeartbeatAt().toString());
        }
        if (!h.missingPartitions().isEmpty()) {
            builder.withDetail("missingPartitions", h.missingPartitions());
        }
        if (!h.topicConfigDrifts().isEmpty()) {
            builder.withDetail("topicConfigDrifts", h.topicConfigDrifts());
        }
    }
}
