package io.github.khopland.varde.compiler;

import java.util.List;

import org.junit.jupiter.api.Test;

import static io.github.khopland.varde.compiler.CompilerTestHarness.SourceFile;
import static io.github.khopland.varde.compiler.CompilerTestHarness.compile;
import static org.assertj.core.api.Assertions.assertThat;

class FlowMethodLinterTest {

    @Test
    void validPlainMethodWorkflowCompilesCleanly() {
        var result = compile(new SourceFile("com.acme.GoodWorkflow", """
            package com.acme;

            import io.github.khopland.varde.TypeRef;
            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.time.Duration;
            import java.time.Instant;
            import java.util.LinkedHashMap;
            import java.util.List;
            import java.util.UUID;

            @VardeName("good-workflow")
            public final class GoodWorkflow implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    Instant started = flow.now();
                    String id = flow.step("gen-id", () -> UUID.randomUUID().toString() + flow.idempotencyKey());
                    flow.compensate("undo-id", () -> {});
                    List<String> items = flow.step("items", new TypeRef<List<String>>() {}, () -> List.of(input, id));
                    LinkedHashMap<String, String> ordered = new LinkedHashMap<>();
                    ordered.put("a", items.getFirst());
                    for (String v : ordered.values()) {
                        flow.step("handle", () -> v);
                    }
                    var branch = flow.fork("side", f -> f.step("nested", () -> started.toString()));
                    flow.sleep(Duration.ofSeconds(5));
                    return branch.join();
                }
            }
            """));

        assertThat(result.success()).isTrue();
        assertThat(result.errors()).isEmpty();
        assertThat(result.warnings()).isEmpty();
    }

    @Test
    void detectsNonDeterminismOutsideStepsAndInPrivateHelpers() {
        var result = compile(new SourceFile("com.acme.NonDetWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.time.Instant;
            import java.util.UUID;

            @VardeName("nondet-workflow")
            public final class NonDetWorkflow implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) throws Exception {
                    Instant now = Instant.now();
                    UUID id = helperUuid();
                    Thread.sleep(10);
                    return now.toString() + id;
                }

                private UUID helperUuid() {
                    return UUID.randomUUID();
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).hasSize(3);
        assertThat(result.errors()).allSatisfy(msg -> assertThat(msg).contains("[varde:non-determinism]"));
    }

    @Test
    void detectsUnorderedCollectionIterationDrivingFlow() {
        var result = compile(new SourceFile("com.acme.HashMapWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.util.HashMap;
            import java.util.Map;

            @VardeName("hashmap-workflow")
            public final class HashMapWorkflow implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    HashMap<String, String> map = new HashMap<>();
                    map.put("a", input);
                    for (String k : map.keySet()) {
                        flow.step("work", () -> k);
                    }
                    Map.of("x", "y").forEach((k, v) -> flow.step("work2", () -> v));
                    return input;
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).hasSize(2);
        assertThat(result.errors()).allSatisfy(msg -> assertThat(msg).contains("[varde:non-determinism]"));
    }

    @Test
    void detectsFlowInsideStepAndIdempotencyKeyOutsideStep() {
        var result = compile(new SourceFile("com.acme.FlowInStepWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.time.Duration;

            @VardeName("flow-in-step")
            public final class FlowInStepWorkflow implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    String bad = flow.idempotencyKey();
                    flow.step("outer", () -> {
                        flow.sleep(Duration.ofSeconds(1));
                        return bad;
                    });
                    return input;
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:idempotency-key-outside-step]"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:flow-in-step]"));
    }

    @Test
    void detectsOuterFlowInForkAndAsyncEscape() {
        var result = compile(new SourceFile("com.acme.EscapeWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.util.concurrent.CompletableFuture;

            @VardeName("escape-workflow")
            public final class EscapeWorkflow implements FlowHandler<String, String> {
                private Flow leaked;

                @Override
                public String run(String input, Flow flow) {
                    this.leaked = flow;
                    flow.fork("branch", f -> flow.step("wrong-flow", () -> input));
                    CompletableFuture.runAsync(() -> flow.step("async", () -> input));
                    return input;
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors().stream().filter(m -> m.contains("[varde:flow-escape]")).count()).isGreaterThanOrEqualTo(3);
    }

    @Test
    void detectsUntypedGenericStepReturn() {
        var result = compile(new SourceFile("com.acme.GenericStepWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.util.List;

            @VardeName("generic-step")
            public final class GenericStepWorkflow implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    List<String> lines = flow.step("lines", () -> List.of(input));
                    return lines.getFirst();
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:untyped-generic-step]"));
    }

    @Test
    void detectsMisplacedCompensateContinueAsNewAndInvalidStepName() {
        var result = compile(new SourceFile("com.acme.MiscFlowErrors", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.time.Duration;

            @VardeName("misc-flow-errors")
            public final class MiscFlowErrors implements FlowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    flow.sleep(Duration.ofSeconds(1));
                    flow.compensate("undo", () -> {});
                    flow.step("bad/name", () -> input);
                    flow.continueAsNew(42);
                    return input;
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:misplaced-compensate]"));
        assertThat(result.errors()).anyMatch(m -> m.contains("[varde:invalid-name]"));
        assertThat(result.errors().stream().filter(m -> m.contains("[varde:continue-as-new]")).count()).isEqualTo(2);
    }

    @Test
    void supportsSuppressWarningsAndSeverityOverrides() {
        var suppressed = compile(new SourceFile("com.acme.SuppressedWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.FlowHandler;
            import java.time.Instant;

            @VardeName("suppressed")
            public final class SuppressedWorkflow implements FlowHandler<String, String> {
                @Override
                @SuppressWarnings("varde:non-determinism")
                public String run(String input, Flow flow) {
                    return Instant.now().toString();
                }
            }
            """));
        assertThat(suppressed.success()).isTrue();

        var turnedOff = compile(
            List.of("-Avarde.severity.non_determinism=OFF"),
            new SourceFile("com.acme.DisabledWorkflow", """
                package com.acme;

                import io.github.khopland.varde.VardeName;
                import io.github.khopland.varde.workflow.Flow;
                import io.github.khopland.varde.workflow.FlowHandler;
                import java.time.Instant;

                @VardeName("disabled")
                public final class DisabledWorkflow implements FlowHandler<String, String> {
                    @Override
                    public String run(String input, Flow flow) {
                        return Instant.now().toString();
                    }
                }
                """)
        );
        assertThat(turnedOff.success()).isTrue();
    }
}
