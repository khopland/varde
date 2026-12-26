package io.github.khopland.varde.compiler;

import org.junit.jupiter.api.Test;

import static io.github.khopland.varde.compiler.CompilerTestHarness.SourceFile;
import static io.github.khopland.varde.compiler.CompilerTestHarness.compile;
import static org.assertj.core.api.Assertions.assertThat;

class BuilderLinterTest {

    @Test
    void detectsBuilderModifierAndStepErrors() {
        var result = compile(new SourceFile("com.acme.BadBuilderWorkflow", """
            package com.acme;

            import io.github.khopland.varde.RetryPolicy;
            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Workflow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Duration;
            import java.time.Instant;
            import java.util.List;

            @VardeName("bad-builder")
            public final class BadBuilderWorkflow implements WorkflowHandler<String, String> {

                public record Approval(String by) {}
                public record Rejection(String reason) {}

                @Override
                public Workflow<String, String> workflow(Workflow.Builder<String, String> steps) {
                    return steps
                        .step("dup", String.class, (run, ctx) -> run.input())
                        .step("dup", List.class, (run, ctx) -> List.of("a"))
                        .sleep("wait", Duration.ofSeconds(1))
                        .retry(RetryPolicy.standard())
                        .compensate("undo", (run, ctx) -> {})
                        .await("approval", Approval.class)
                        .where(Rejection.class, (run, sig) -> true)
                        .awaitChild("wait-child", "never-started")
                        .when("branch", (run, ctx) -> Instant.now().isAfter(Instant.EPOCH), b -> b.step("inner", (r, c) -> {}))
                        .returns(String.class);
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:builder-invalid]") && m.contains("Duplicate workflow step name \"dup\""));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:untyped-generic-step]") && m.contains("List.class"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:builder-invalid]") && m.contains(".retry(...)"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:builder-invalid]") && m.contains(".compensate(...)"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:builder-invalid]") && m.contains(".where("));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:builder-invalid]") && m.contains("never-started"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:non-determinism]") && m.contains("Instant.now()"));
    }
}
