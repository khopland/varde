package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.TypeRef;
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
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Tests that check new code against runs that are under way. */
final class ReplayTest {

    record Approval(String by, int amount) {}

    record Receipt(String id) {}

    interface Order extends WorkflowSpec<String, String> {}

    private static final JacksonPayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    /** The same for every release, as the time of the database is. */
    private final VardeTestClock clock = new VardeTestClock();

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

    /** {@code wait-first}, {@code pay}, {@code cool-off}, {@code ship}, with {@code change} between pay and cool-off. */
    private static WorkflowHandler<String, String> order(Consumer<Flow> change) {
        return Workflow.forSpec(Order.class).method((_, flow) -> {
            flow.sleep("wait-first", Duration.ofMinutes(10));
            Receipt receipt = flow.step("pay", () -> new Receipt("r-" + flow.businessKey()));
            change.accept(flow);
            flow.sleep("cool-off", Duration.ofHours(1));
            flow.step("ship", () -> {});
            return receipt.id();
        });
    }

    private static void check(Flow flow) {
        flow.step("check", () -> {});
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

        ReplayResult unpatched = Workflow.runner(order(ReplayTest::check)).replay(cooling, CODECS);
        assertThat(unpatched.problems()).singleElement().satisfies(problem -> {
            assertThat(problem.kind()).isEqualTo(ReplayResult.Kind.CODE_CHANGED);
            assertThat(problem.stepPath()).isEqualTo("cool-off");
        });
        assertThatThrownBy(unpatched::assertCompatible).isInstanceOf(AssertionError.class)
            .hasMessageContaining("CODE_CHANGED").hasMessageContaining("patched(");

        ReplayResult patched = Workflow.runner(order(flow -> {
            if (flow.patched("fraud-check")) {
                check(flow);
            }
        })).replay(cooling, CODECS).assertCompatible();
        assertThat(patched.patches()).containsExactly(Map.entry("fraud-check", false));
        assertThat(patched.resumesAt()).containsExactly("cool-off");

        ReplayResult retyped = Workflow.runner(Workflow.forSpec(Order.class).method((_, flow) -> {
            flow.sleep("wait-first", Duration.ofMinutes(10));
            int paid = flow.step("pay", TypeRef.of(Integer.class), () -> 1);
            flow.sleep("cool-off", Duration.ofHours(1));
            return "" + paid;
        })).replay(cooling, CODECS);
        assertThat(retyped.problems()).singleElement().satisfies(problem -> {
            assertThat(problem.kind()).isEqualTo(ReplayResult.Kind.UNREADABLE);
            assertThat(problem.message()).contains("step 'pay'");
        });
        assertThatThrownBy(() -> RunSnapshot.parse("something else")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aReplayLeavesTheBranchesThatLostARaceWhereTheyStopped() {
        WorkflowHandler<String, String> code = Workflow.forSpec(Order.class)
            .method((_, flow) -> {
                flow.race("first", slow -> {
                    slow.sleep("slow", Duration.ofHours(1));
                    return "slow";
                }, fast -> fast.step("fast", () -> "fast"));
                flow.sleep("after", Duration.ofHours(1));
                return "done";
            });
        release(code, (workflows, tester) -> {
            RunHandle<String> run = tester.start(Order.class, "race", "x");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            ReplayResult replay = tester.replay(workflows.admin().snapshot(run.id()).orElseThrow()).assertCompatible();
            assertThat(replay.resumesAt()).containsExactly("after");
        });
    }

    @Test
    void anOperatorCanSignalARunByTheNameOfTheSignalAndCheckItAgainstTheCode() {
        WorkflowHandler<String, String> approved = Workflow.forSpec(Order.class)
            .method((_, flow) -> flow.await("approve", Approval.class).by());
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
        });
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
