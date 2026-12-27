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
        "io.github.khopland.varde.spring.VardeAdminController$PauseRequest",
        "io.github.khopland.varde.spring.VardeAdminController$DiscardDeadLettersRequest",
        "io.github.khopland.varde.spring.VardeAdminController$RevivePayloadRequest",
        "io.github.khopland.varde.spring.VardeAdminController$ManualTaskRequest",
        "io.github.khopland.varde.spring.VardeAdminController$SuspendRequest",
        "io.github.khopland.varde.spring.VardeAdminController$BulkActionRequest",
        "io.github.khopland.varde.spring.VardeAdminController$RescheduleRequest",
        "io.github.khopland.varde.spring.VardeAdminController$RateLimitRequest",
        "io.github.khopland.varde.spring.VardeAdminController$ConcurrencyRequest",
        "io.github.khopland.varde.spring.VardeAdminController$QueryRequest",
        "io.github.khopland.varde.spring.VardeAdminController$DryRunRequest",
        "io.github.khopland.varde.spring.VardeAdminController$DryRunResponse",
        "io.github.khopland.varde.spring.VardeFeedAdminController$PauseRequest",
        "io.github.khopland.varde.spring.VardeFeedAdminController$SeekRequest",
        "io.github.khopland.varde.spring.VardeFeedAdminController$ReplayRequest",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$RunsPage",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ReasonRequest",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ResetRequest",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ActionResult"
    };

    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        for (String name : JSON_TYPES) {
            hints.reflection().registerType(TypeReference.of(name), MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
                MemberCategory.INVOKE_PUBLIC_METHODS, MemberCategory.ACCESS_DECLARED_FIELDS);
        }
    }
}
