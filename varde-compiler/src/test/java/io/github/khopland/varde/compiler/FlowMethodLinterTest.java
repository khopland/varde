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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Duration;
            import java.time.Instant;
            import java.util.LinkedHashMap;
            import java.util.List;
            import java.util.UUID;

            @VardeName("good-workflow")
            public final class GoodWorkflow implements WorkflowHandler<String, String> {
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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Instant;
            import java.util.UUID;

            @VardeName("nondet-workflow")
            public final class NonDetWorkflow implements WorkflowHandler<String, String> {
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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.util.HashMap;
            import java.util.Map;

            @VardeName("hashmap-workflow")
            public final class HashMapWorkflow implements WorkflowHandler<String, String> {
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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Duration;

            @VardeName("flow-in-step")
            public final class FlowInStepWorkflow implements WorkflowHandler<String, String> {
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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.util.concurrent.CompletableFuture;

            @VardeName("escape-workflow")
            public final class EscapeWorkflow implements WorkflowHandler<String, String> {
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
    void knowsTheBranchesOfRacesAndLoops() {
        var result = compile(new SourceFile("com.acme.BranchWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Duration;
            import java.util.List;

            @VardeName("branch-workflow")
            public final class BranchWorkflow implements WorkflowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    List<String> lines = flow.stepList("lines", String.class, () -> List.of(input));
                    flow.compensate("forget", () -> {});
                    List<String> done = flow.mapParallel("line", lines, 4, (branch, line) -> branch.step("work", () -> line));
                    flow.forEachParallel("each", done, (branch, line) -> branch.sleep(Duration.ofSeconds(1)));
                    flow.joinAll(List.of(flow.fork("a", f -> "a"), flow.fork("b", f -> "b")));
                    flow.race("listed", List.of(f -> f.step("x", () -> "x"), f -> "b"));
                    return flow.race("first", f -> f.step("fast", () -> "a"), f -> {
                        f.sleep(Duration.ofHours(1));
                        return "late";
                    });
                }
            }
            """));

        assertThat(result.errors()).isEmpty();
        assertThat(result.warnings()).isEmpty();
        assertThat(result.success()).isTrue();
    }

    @Test
    void detectsTheOuterFlowAndUnorderedItemsInRacesAndLoops() {
        var result = compile(new SourceFile("com.acme.WrongBranches", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.util.HashSet;
            import java.util.List;

            @VardeName("wrong-branches")
            public final class WrongBranches implements WorkflowHandler<String, String> {
                @Override
                public String run(String input, Flow flow) {
                    HashSet<String> items = new HashSet<>(List.of(input));
                    flow.forEachParallel("each", items, (branch, item) -> flow.step("wrong", () -> item));
                    flow.race("listed", List.of(f -> flow.step("wrong", () -> "x"), f -> "b"));
                    flow.step("outer", () -> flow.race("inner", f -> "a", f -> "b"));
                    return flow.race("a/b", f -> flow.step("wrong", () -> "a"), f -> "b");
                }
            }
            """));

        assertThat(result.success()).isFalse();
        assertThat(result.errors()).filteredOn(m -> m.contains("[varde:flow-escape]")).hasSize(3);
        assertThat(result.errors()).filteredOn(m -> m.contains("[varde:non-determinism]")).hasSize(1);
        assertThat(result.errors()).filteredOn(m -> m.contains("[varde:flow-in-step]")).hasSize(1);
        assertThat(result.errors()).filteredOn(m -> m.contains("[varde:invalid-name]")).hasSize(1);
    }

    @Test
    void detectsUntypedGenericStepReturn() {
        var result = compile(new SourceFile("com.acme.GenericStepWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.util.List;

            @VardeName("generic-step")
            public final class GenericStepWorkflow implements WorkflowHandler<String, String> {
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
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Duration;

            @VardeName("misc-flow-errors")
            public final class MiscFlowErrors implements WorkflowHandler<String, String> {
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
    void checksTheLambdaOfAWorkflowWithoutAClass() {
        var result = compile(new SourceFile("com.acme.Lambdas", """
            package com.acme;

            import io.github.khopland.varde.workflow.Workflow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import io.github.khopland.varde.workflow.WorkflowSpec;
            import java.time.Instant;

            public final class Lambdas {
                interface Greeting extends WorkflowSpec<String, String> {}

                WorkflowHandler<String, String> greeting() {
                    return Workflow.forSpec(Greeting.class)
                        .configure(options -> options.batchSize(10))
                        .method((input, flow) -> flow.step("greet", () -> "hi") + Instant.now());
                }
            }
            """));
        assertThat(result.errors()).singleElement().asString().contains("[varde:non-determinism]", "Instant.now()");
    }

    @Test
    void supportsSuppressWarningsAndSeverityOverrides() {
        var suppressed = compile(new SourceFile("com.acme.SuppressedWorkflow", """
            package com.acme;

            import io.github.khopland.varde.VardeName;
            import io.github.khopland.varde.workflow.Flow;
            import io.github.khopland.varde.workflow.WorkflowHandler;
            import java.time.Instant;

            @VardeName("suppressed")
            public final class SuppressedWorkflow implements WorkflowHandler<String, String> {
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
                import io.github.khopland.varde.workflow.WorkflowHandler;
                import java.time.Instant;

                @VardeName("disabled")
                public final class DisabledWorkflow implements WorkflowHandler<String, String> {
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
