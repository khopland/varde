package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Runs that are under way when the steps of their workflow change, and tests that check new code against such runs. */
final class PatchTest {

    record Approval(String by, int amount) {}

    record Receipt(String id) {}

    record Invoice(String address) {}

    interface Order extends WorkflowSpec<String, String> {}

    private static final JacksonPayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    /** The same for every release, as the time of the database is. */
    private final VardeTestClock clock = new VardeTestClock();
    /** {@code key:step} for each step that ran. */
    private final List<String> ran = new CopyOnWriteArrayList<>();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    /** Does {@code work} on a node with this code. */
    private void release(WorkflowHandler<?, ?> code, BiConsumer<VardeWorkflows, WorkflowTester> work) {
        VardeWorkflows workflows = VardeWorkflows.of(code);
        try (Varde varde = Varde.builder(db.dataSource())
            .migrateSchema(false)
            .codecs(CODECS)
            .clockOffsetSupplier(clock)
            .configure(workflows)
            .build(); VardeTester tester = VardeTester.of(List.of(varde), clock::advance)) {
            clock.attach(varde);
            tester.setManualProcessing(true);
            varde.start();
            work.accept(workflows, WorkflowTester.of(workflows, tester));
        }
    }

    private void step(Workflow.Run<String> run, String name) {
        ran.add(run.businessKey() + ":" + name);
    }

    /** {@code wait-first}, {@code pay}, {@code cool-off}, {@code ship}, with {@code change} between pay and cool-off. */
    private WorkflowHandler<String, String> order(Consumer<Workflow.Builder<String, String>> change) {
        Workflow.Builder<String, String> steps = Workflow.forSpec(Order.class)
            .sleep("wait-first", Duration.ofMinutes(10))
            .step("pay", Receipt.class, (run, _) -> {
                step(run, "pay");
                return new Receipt("r-" + run.businessKey());
            });
        change.accept(steps);
        return steps
            .sleep("cool-off", Duration.ofHours(1))
            .doStep("ship", (run, _) -> step(run, "ship"))
            .returns((run, ctx) -> ctx.require(run, Receipt.class).id());
    }

    private WorkflowHandler<String, String> withCheck() {
        return order(steps -> steps.patched("fraud-check", check -> check.doStep("check", (run, _) -> step(run, "check"))));
    }

    @Test
    void aPatchLeavesRunsThatHadGonePastItAsTheyWere() {
        Map<String, UUID> ids = new HashMap<>();
        release(order(_ -> {}), (_, tester) -> {
            RunHandle<String> past = tester.start(Order.class, "past", "x");
            tester.drive(past);
            tester.advance(Duration.ofMinutes(11));
            tester.drive(past); // pays, and sleeps in cool-off
            RunHandle<String> before = tester.start(Order.class, "before", "x");
            tester.drive(before); // sleeps in wait-first
            ids.put("past", past.id());
            ids.put("before", before.id());
        });
        assertThat(ran).containsExactly("past:pay");

        release(withCheck(), (workflows, tester) -> {
            RunHandle<String> fresh = tester.start(Order.class, "fresh", "x");
            for (String key : List.of("past", "before")) {
                assertThat(tester.runToEnd(workflows.run(Order.class, ids.get(key)).orElseThrow()))
                    .isEqualTo(new RunOutcome.Completed<>("r-" + key));
            }
            assertThat(tester.runToEnd(fresh)).isEqualTo(new RunOutcome.Completed<>("r-fresh"));

            WorkflowAdmin.RunDetails details = workflows.admin().details(ids.get("past")).orElseThrow();
            assertThat(details.journal()).filteredOn(e -> e.stepPath().equals("fraud-check"))
                .singleElement().satisfies(e -> assertThat(e.kind()).isEqualTo(EventKind.BRANCH));
        });
        assertThat(ran).as("only the runs that got to the patch with the new code check")
            .containsExactlyInAnyOrder("past:pay", "past:ship", "before:pay", "before:check", "before:ship",
                "fresh:pay", "fresh:check", "fresh:ship");
    }

    @Test
    void aRunKeepsToWhatItsPatchChoseAndThePatchCanGoWhenNoRunNeedsTheOldSteps() {
        Map<String, UUID> ids = new HashMap<>();
        release(withCheck(), (_, tester) -> {
            RunHandle<String> run = tester.start(Order.class, "checked", "x");
            tester.drive(run);
            tester.advance(Duration.ofMinutes(11));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            ids.put("checked", run.id());
        });
        assertThat(ran).containsExactly("checked:pay", "checked:check");

        // The patch is gone and its steps are where it was: they have the same paths
        WorkflowHandler<String, String> inline = order(steps -> steps.doStep("check", (run, _) -> step(run, "check")));
        release(inline, (workflows, tester) -> {
            RunSnapshot snapshot = workflows.admin().snapshot(ids.get("checked")).orElseThrow();
            assertThat(tester.replay(snapshot).assertCompatible().resumesAt()).containsExactly("cool-off");
            assertThat(tester.runToEnd(workflows.run(Order.class, ids.get("checked")).orElseThrow()))
                .isEqualTo(new RunOutcome.Completed<>("r-checked"));
        });
        assertThat(ran).containsExactly("checked:pay", "checked:check", "checked:ship");
    }

    @Test
    void aPatchCanReplaceStepsAndKeepTheOldOnesForRunsThatHadDoneThem() {
        WorkflowHandler<String, String> v1 = Workflow.forSpec(Order.class)
            .step("pay", Receipt.class, (run, _) -> new Receipt("card-" + run.businessKey()))
            .await("approve", Approval.class)
            .returns((run, ctx) -> ctx.require(run, Receipt.class).id());
        WorkflowHandler<String, String> v2 = Workflow.forSpec(Order.class)
            .patched("invoice", invoice -> invoice.step("bill", Invoice.class, (_, _) -> new Invoice("Main Street")),
                old -> old.step("pay", Receipt.class, (run, _) -> new Receipt("card-" + run.businessKey())))
            .await("approve", Approval.class)
            .returns((run, ctx) -> ctx.probe(run, Receipt.class).map(Receipt::id)
                .orElseGet(() -> ctx.require(run, Invoice.class).address()));
        Map<String, UUID> ids = new HashMap<>();
        release(v1, (_, tester) -> {
            RunHandle<String> run = tester.start(Order.class, "old", "x");
            tester.drive(run);
            ids.put("old", run.id());
        });
        release(v2, (workflows, tester) -> {
            RunHandle<String> fresh = tester.start(Order.class, "new", "x");
            tester.drive(fresh);
            for (UUID id : List.of(ids.get("old"), fresh.id())) {
                workflows.signal(id, new Approval("ann", 5));
            }
            tester.driveAll();
            assertThat(workflows.run(Order.class, ids.get("old")).orElseThrow().outcome())
                .contains(new RunOutcome.Completed<>("card-old"));
            assertThat(fresh.outcome()).contains(new RunOutcome.Completed<>("Main Street"));
        });
    }

    @Test
    void aStepCannotHaveTheNameOfOneInAPatchBesideIt() {
        assertThatThrownBy(() -> Workflow.forSpec(Order.class)
            .patched("p", p -> p.doStep("a", (_, _) -> {}))
            .doStep("a", (_, _) -> {})
            .build())
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate workflow step path: 'a'");
        assertThat(Workflow.forSpec(Order.class)
            .patched("p", p -> p.doStep("a", (_, _) -> {}), old -> old.doStep("a", (_, _) -> {}))
            .build().stepGraph())
            .singleElement().satisfies(patch -> {
                assertThat(patch.kind()).isEqualTo("PATCH");
                assertThat(patch.children()).extracting(StepDescriptor::path).containsExactly("a", "a");
            });
    }

    @Test
    void aReplayFindsWhatNewCodeWouldDoWrongWithARunThatIsUnderWay() {
        Map<String, String> snapshots = new HashMap<>();
        release(order(_ -> {}), (workflows, tester) -> {
            RunHandle<String> run = tester.start(Order.class, "o-1", "x");
            tester.drive(run);
            tester.advance(Duration.ofMinutes(11));
            tester.drive(run);
            snapshots.put("cooling", workflows.admin().snapshot(run.id()).orElseThrow().text());
        });
        RunSnapshot cooling = RunSnapshot.parse(snapshots.get("cooling"));
        assertThat(cooling.workflowName()).isEqualTo(WorkflowDescriptor.nameOf(Order.class));
        assertThat(cooling.businessKey()).isEqualTo("o-1");
        assertThat(cooling.status()).isEqualTo(RunStatus.WAITING);

        ReplayResult same = Workflow.runner(order(_ -> {})).replay(cooling, CODECS).assertCompatible();
        assertThat(same.resumesAt()).containsExactly("cool-off");

        ReplayResult unpatched = Workflow.runner(order(steps -> steps.doStep("check", (_, _) -> {})))
            .replay(cooling, CODECS);
        assertThat(unpatched.problems()).singleElement().satisfies(problem -> {
            assertThat(problem.kind()).isEqualTo(ReplayResult.Kind.OUT_OF_ORDER);
            assertThat(problem.stepPath()).isEqualTo("check");
        });
        assertThatThrownBy(unpatched::assertCompatible).isInstanceOf(AssertionError.class)
            .hasMessageContaining("OUT_OF_ORDER").hasMessageContaining("patched(...)");

        ReplayResult patched = Workflow.runner(withCheck()).replay(cooling, CODECS).assertCompatible();
        assertThat(patched.patches()).containsExactly(Map.entry("fraud-check", false));
        assertThat(patched.resumesAt()).containsExactly("cool-off");

        ReplayResult renamed = Workflow.runner(Workflow.forSpec(Order.class)
            .sleep("wait-first", Duration.ofMinutes(10))
            .step("charge", Receipt.class, (_, _) -> new Receipt("r"))
            .sleep("cool-off", Duration.ofHours(1))
            .returns((run, ctx) -> ctx.require(run, Receipt.class).id())).replay(cooling, CODECS);
        assertThat(renamed.problems()).extracting(ReplayResult.Problem::kind, ReplayResult.Problem::stepPath)
            .contains(org.assertj.core.groups.Tuple.tuple(ReplayResult.Kind.UNKNOWN_STEP, "pay"),
                org.assertj.core.groups.Tuple.tuple(ReplayResult.Kind.OUT_OF_ORDER, "charge"));

        ReplayResult retyped = Workflow.runner(Workflow.forSpec(Order.class)
            .sleep("wait-first", Duration.ofMinutes(10))
            .step("pay", Integer.class, (_, _) -> 1)
            .sleep("cool-off", Duration.ofHours(1))
            .returns((_, _) -> "")).replay(cooling, CODECS);
        assertThat(retyped.problems()).singleElement().satisfies(problem -> {
            assertThat(problem.kind()).isEqualTo(ReplayResult.Kind.UNREADABLE);
            assertThat(problem.stepPath()).isEqualTo("pay");
        });
        assertThatThrownBy(() -> RunSnapshot.parse("something else")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aReplayLeavesTheBranchesThatLostARaceWhereTheyStopped() {
        WorkflowHandler<String, String> code = Workflow.forSpec(Order.class)
            .race("first", slow -> slow.sleep("slow", Duration.ofHours(1)), fast -> fast.doStep("fast", (_, _) -> {}))
            .sleep("after", Duration.ofHours(1))
            .returns((_, _) -> "done");
        release(code, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Order.class, "race", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            ReplayResult replay = tester.replay(workflows.admin().snapshot(run.id()).orElseThrow()).assertCompatible();
            assertThat(replay.resumesAt()).containsExactly("after");
        });
    }

    @Test
    void anOperatorCanSignalARunByTheNameOfTheSignalAndCheckItAgainstTheCode() {
        WorkflowHandler<String, String> code = Workflow.forSpec(Order.class)
            .await("approve", Approval.class)
            .returns((_, ctx) -> "");
        WorkflowHandler<String, String> approved = Workflow.forSpec(Order.class)
            .await("approve", Approval.class)
            .returns((run, ctx) -> ctx.require(run, Approval.class).by());
        release(approved, (workflows, tester) -> {
            WorkflowAdmin admin = workflows.admin();
            RunHandle<String> run = tester.start(Order.class, "o-1", "x");
            tester.drive(run);
            String name = io.github.khopland.varde.extension.SpecResolver.resolveName(Approval.class);
            assertThat(admin.signalNames(WorkflowDescriptor.nameOf(Order.class))).contains(List.of(name));
            assertThat(admin.replay(run.id()).orElseThrow().assertCompatible().resumesAt()).containsExactly("approve");

            assertThatThrownBy(() -> admin.signal(run.id(), "nothing", null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(name);
            assertThatThrownBy(() -> admin.signal(run.id(), name, bytes("{not json"), null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(Approval.class.getName());
            assertThat(admin.signal(UUID.randomUUID(), name, null, null)).isEqualTo(SignalDelivery.NOT_FOUND);

            assertThat(admin.signal(run.id(), name, bytes("{\"by\":\"ann\",\"amount\":3}"), "once"))
                .isEqualTo(SignalDelivery.DELIVERED);
            assertThat(admin.signal(run.id(), name, bytes("{\"by\":\"bob\",\"amount\":3}"), "once"))
                .isEqualTo(SignalDelivery.DUPLICATE);
            tester.drive(run);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>("ann"));
            assertThat(admin.replay(run.id()).orElseThrow().assertCompatible().resumesAt()).isEmpty();
            assertThat(Workflow.runner(code).replay(admin.snapshot(run.id()).orElseThrow(), CODECS).compatible()).isTrue();
        });
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
