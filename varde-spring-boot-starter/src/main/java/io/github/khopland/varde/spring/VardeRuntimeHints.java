package io.github.khopland.varde.spring;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.aot.hint.TypeReference;

/**
 * Registers for native images what the endpoints of the starter read and write as JSON. What the other modules need is in
 * the {@code reachability-metadata.json} of their own jars, which GraalVM finds by itself.
 */
public final class VardeRuntimeHints implements RuntimeHintsRegistrar {

    /** By name, since the controllers need jars that are optional. */
    private static final String[] JSON_TYPES = {
        "io.github.khopland.varde.spring.VardeActuatorEndpoint$QueueTotals",
        "io.github.khopland.varde.spring.VardeAdminRequests$PauseRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$DiscardDeadLettersRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$RevivePayloadRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$ManualTaskRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$SuspendRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$BulkActionRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$RescheduleRequest",
        "io.github.khopland.varde.spring.VardeRateLimitController$RateLimitRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$ConcurrencyRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$QueryRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$DryRunRequest",
        "io.github.khopland.varde.spring.VardeAdminRequests$DryRunResponse",
    };

    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        for (String name : JSON_TYPES) {
            hints.reflection().registerType(TypeReference.of(name), MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS, MemberCategory.ACCESS_DECLARED_FIELDS);
        }
    }
}
