package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * Snapshot of node health, partition readiness, and rolling-deploy topic configuration parity.
 */
public record VardeHealth(
    Status status,
    long nodeId,
    boolean running,
    boolean fenced,
    boolean lastHeartbeatOk,
    @Nullable Instant lastHeartbeatAt,
    List<String> missingPartitions,
    List<String> topicConfigDrifts
) {

    public enum Status {
        UP,
        DEGRADED,
        DOWN
    }
}
