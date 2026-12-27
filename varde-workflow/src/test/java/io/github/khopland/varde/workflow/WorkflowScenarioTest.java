package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.Chaos;
import io.github.khopland.varde.junit.CrashPoints;
import io.github.khopland.varde.junit.CrashReport;
import io.github.khopland.varde.junit.VardeExtension;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

/** Crashes and failing steps in workflows, some of them wrong on purpose. */
final class WorkflowScenarioTest {

    interface Shipping extends WorkflowSpec<String, String> {}

    interface Given extends WorkflowSpec<String, String> {}

    interface Sub extends WorkflowSpec<String, String> {}

    record Approval(String by) {}

    record Late(int number) {}

    /** What the steps have taken and not given back, and how often they did it. */
    private final Map<String, Integer> taken = new ConcurrentHashMap<>();
    private final Map<String, Integer> calls = new ConcurrentHashMap<>();
    private final AtomicReference<String> wrong = new AtomicReference<>("");
    private final AtomicReference<Workflow.Method<String, String>> method = new AtomicReference<>();

    private final VardeWorkflows workflows = VardeWorkflows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.standard().attempts(2)))
        .handlers(
            Workflow.forSpec(Shipping.class)
                .method((input, flow) -> {
                    flow.step("stock", () -> take("stock", input));
                    flow.compensate("undo-stock", () -> giveBack("stock", input));
                    flow.step("load", () -> {});
                    flow.transactVoid("pay", _ -> take("pay", input));
                    flow.compensate("undo-pay", () -> giveBack("pay", input));
                    flow.await("approval", Approval.class);
                    flow.step("ship", () -> take("ship", input));
                    flow.compensate("undo-ship", () -> giveBack("ship", input));
                    flow.step("notify", () -> {});
                    return input;
                }),
            Workflow.forSpec(Given.class).method((input, flow) -> method.get().run(input, flow)),
            Workflow.forSpec(Sub.class).method((input, flow) -> {
                flow.step("sub-stock", () -> take("sub-stock", input));
                flow.compensate("undo", () -> giveBack("sub-stock", input));
                flow.step("sub-pay", () -> take("sub-pay", input));
                flow.compensate("undo", () -> giveBack("sub-pay", input));
                return input;
            }))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(workflows));

    private final AtomicReference<List<Integer>> order = new AtomicReference<>();
    private WorkflowTester tester;

    @BeforeEach
    void setUp() {
        tester = WorkflowTester.of(workflows, ext.tester());
    }

    private void take(String what, String input) {
        taken.put(what + " " + input, 1);
        calls.merge(what + " " + input, 1, Integer::sum);
    }

    private void giveBack(String what, String input) {
        if (wrong.get().equals("throws " + what)) {
            throw new IllegalStateException("can't give back " + what);
        }
        if (!wrong.get().equals("forgets " + what)) {
            taken.remove(what + " " + input);
        }
    }

    private List<String> left(int run) {
        return taken.keySet().stream().filter(key -> key.endsWith(" in-" + run)).sorted().toList();
    }

    private WorkflowScenario<String, String> shipping() {
        return tester.scenario(Shipping.class, run -> "in-" + run).whenStarted((run, _) -> run.signal(new Approval("bo")));
    }

    private static String ofBoth(String input, Flow flow, WorkflowScenarioTest test) {
        flow.step("stock", () -> test.take("stock", input));
        flow.compensate("undo-stock", () -> test.giveBack("stock", input));
        flow.child("sub", Sub.class, input);
        flow.transactVoid("pay", _ -> test.take("pay", input));
        flow.compensate("undo-pay", () -> test.giveBack("pay", input));
        try {
            flow.step("extra", () -> test.take("extra", input));
        } catch (StepFailedException e) {
            flow.step("without extra", () -> {});
        }
        flow.step("notify", () -> {});
        return input;
    }

    // ---- crashes ----

    @Test
    void aWorkflowSurvivesEveryCrash() {
        CrashReport report = shipping().assertSurvivesEveryCrash(run ->
            assertThat(left(run)).containsExactly("pay in-" + run, "ship in-" + run, "stock in-" + run));

        assertThat(report.points()).extracting(CrashReport.Point::place).contains("before step 'stock'",
            "after the code of step 'stock', before its result was saved", "after the code of step 'pay', before its transaction was committed",
            "after step 'pay' was committed", "before the commit of the task");
        assertThat(report.skipped()).isEmpty();
    }

    private static String withBranches(String input, Flow flow, WorkflowScenarioTest test) {
        String first = flow.race("first",
            branch -> {
                branch.step("hold", () -> test.take("hold", input));
                branch.compensate("undo-hold", () -> test.giveBack("hold", input));
                return branch.await("never", Approval.class).toString();
            },
            branch -> {
                branch.sleep(Duration.ofHours(1));
                branch.step("late", () -> test.take("late", input));
                branch.compensate("undo-late", () -> test.giveBack("late", input));
                return "late";
            });
        flow.forEachParallel("item", List.of("a", "b", "c"), 2, (branch, item) -> {
            branch.step("work", () -> test.take(item, input));
            branch.compensate("undo-" + item, () -> test.giveBack(item, input));
        });
        flow.step("notify", () -> {});
        return first;
    }

    @Test
    void aWorkflowWithARaceAndALoopSurvivesEveryCrashAndIsUndone() {
        method.set((input, flow) -> withBranches(input, flow, this));

        CrashReport crashes = tester.assertSurvivesEveryCrash(Given.class, run -> "in-" + run, run ->
            assertThat(left(run)).containsExactly("a in-" + run, "b in-" + run, "c in-" + run, "hold in-" + run, "late in-" + run));
        assertThat(crashes.points()).hasSize(14);

        CompensationReport undone = tester.assertCompensates(Given.class, run -> "in-" + run, run -> assertThat(left(run)).isEmpty());
        assertThat(undone.failures()).extracting(CompensationReport.Failure::step).hasSize(6);
    }

    @Test
    void aWorkflowWithAChildSurvivesEveryCrash() {
        method.set((input, flow) -> ofBoth(input, flow, this));

        CrashReport report = tester.assertSurvivesEveryCrash(Given.class, run -> "in-" + run, run ->
            assertThat(left(run)).hasSize(5));

        assertThat(report.points()).extracting(CrashReport.Point::place)
            .contains("before step 'sub-pay'", "after step 'pay' was committed");
    }

    @Test
    void aFailingWorkflowSurvivesEveryCrashOfItsCompensation() {
        method.set((input, flow) -> {
            flow.step("stock", () -> take("stock", input));
            flow.compensate("undo", () -> giveBack("stock", input));
            throw new IllegalStateException("sold out");
        });

        assertThat(tester.assertSurvivesEveryCrash(Given.class, run -> "in-" + run, run -> assertThat(left(run)).isEmpty()).points())
            .extracting(CrashReport.Point::place)
            .contains("before undoing step 'stock'", "after undoing step 'stock', before that was saved");
    }

    @Test
    void findsAStepThatMustNotRunTwice() {
        method.set((input, flow) -> {
            flow.step("pay", () -> CrashPoints.call("the gateway", () -> {
                take("pay", input);
                return true;
            }));
            return input;
        });

        assertThatThrownBy(() -> tester.assertSurvivesEveryCrash(Given.class, run -> "in-" + run,
            run -> assertThat(calls.get("pay in-" + run)).isEqualTo(1)))
            .hasMessageContainingAll("does not survive 2 of ", "after the gateway, at WorkflowScenarioTest.",
                "after the code of step 'pay', before its result was saved", "expected: 1");
    }

    // ---- compensations ----

    @Test
    void aWorkflowIsUndoneFromEachStep() {
        CompensationReport report = shipping().assertCompensates(run -> assertThat(left(run)).isEmpty());

        assertThat(report.failures()).extracting(CompensationReport.Failure::undone).containsExactly(List.of(), List.of("stock"),
            List.of("stock"), List.of("pay", "stock"), List.of("ship", "pay", "stock"));
        assertThat(report.failures().getLast().kept()).containsExactly("load");
        assertThat(report.failures().getLast().step()).startsWith("'notify' of ");
    }

    @Test
    void aWorkflowIsUndoneFromEachStepAndThoseOfItsChild() {
        method.set((input, flow) -> ofBoth(input, flow, this));

        CompensationReport report = tester.assertCompensates(Given.class, run -> "in-" + run, run ->
            assertThat(left(run)).isSubsetOf("extra in-" + run, "sub-pay in-" + run, "sub-stock in-" + run));

        assertThat(report.failures()).extracting(CompensationReport.Failure::handled)
            .containsExactly(false, false, false, false, true, false);
        assertThat(report.failures()).extracting(CompensationReport.Failure::undone).containsExactly(
            List.of(), List.of("stock"), List.of("stock", "sub-stock"), List.of("stock"), List.of(), List.of("pay", "stock"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"stock", "pay", "ship"})
    void findsACompensationThatThrows(String step) {
        wrong.set("throws " + step);

        assertThatThrownBy(() -> shipping().assertCompensates(_ -> {})).isInstanceOf(AssertionError.class)
            .hasMessageContainingAll("The workflow is not undone when step ", "can't give back " + step, "use only(");
    }

    @Test
    void findsACompensationThatForgetsSomething() {
        wrong.set("forgets pay");

        assertThatThrownBy(() -> shipping().assertCompensates(run -> assertThat(left(run)).as("left").isEmpty()))
            .hasMessageContainingAll("when step 'ship' of ", "[left]", "pay in-", "only(4)");
        assertThatThrownBy(() -> shipping().only(4).assertCompensates(run -> assertThat(left(run)).isEmpty())).hasMessageContaining("only(4)");
        assertThat(shipping().only(3).assertCompensates(run -> assertThat(left(run)).isEmpty()).failures()).hasSize(1);
    }

    @Test
    void saysWhenThereIsNothingToTest() {
        method.set((input, flow) -> flow.step("only", () -> input));
        assertThatThrownBy(() -> tester.assertCompensates(Given.class, run -> "in-" + run, _ -> {}))
            .hasMessageContaining("undo anything, so there is nothing to test");
        method.set((_, _) -> {
            throw new IllegalStateException("broken");
        });
        assertThatThrownBy(() -> tester.assertCompensates(Given.class, run -> "in-" + run, _ -> {}))
            .hasMessageContaining("does not complete without a failing step");
    }

    @Test
    void triesNoMoreStepsThanTheMost() {
        method.set((input, flow) -> {
            for (int i = 0; i < 9; i++) {
                String step = "step-" + i;
                flow.step(step, () -> take(step, input));
                flow.compensate("undo", () -> giveBack(step, input));
            }
            return input;
        });
        assertThat(tester.scenario(Given.class, run -> "in-" + run).maxPoints(3).assertCompensates(run -> assertThat(left(run)).isEmpty())
            .failures()).extracting(CompensationReport.Failure::number).hasSize(3);
    }

    // ---- chaos ----

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3})
    void aWorkflowGetsEverySignalInChaos(long seed) {
        method.set((input, flow) -> {
            List<Integer> numbers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                numbers.add(flow.await("late", Late.class).number());
                flow.sleep(Duration.ofSeconds(1));
            }
            flow.step("done", () -> take("done", input));
            order.set(List.copyOf(numbers));
            return String.valueOf(numbers.stream().mapToInt(i -> i).sum());
        });

        assertThat(ext.tester().withChaos(Chaos.seeded(seed).lateStarts(0.5), () -> {
            RunHandle<String> run = tester.start(Given.class, "chaos", "in-0");
            for (int i = 1; i <= 4; i++) {
                run.signal(new Late(i));
            }
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("10"));
        }).injected()).anyMatch(line -> line.startsWith("late by "));
        assertThat(order.get()).as("a run gets its signals in the order they were sent").containsExactly(1, 2, 3, 4);
    }
}
