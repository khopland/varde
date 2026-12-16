package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class WorkflowChildTest {

    private static final SignalRef<String> GO = SignalRef.of("go", String.class);
    private static final WorkflowRef<String, String> CHILD = WorkflowRef.of("child", String.class, String.class);
    private static final WorkflowRef<String, String> PARENT = WorkflowRef.of("parent", String.class, String.class);

    private final AtomicReference<WorkflowHandler<String, String>> childBody =
        new AtomicReference<>((flow, in) -> in);
    private final AtomicReference<WorkflowHandler<String, String>> parentBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(CHILD, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, in) -> childBody.get().run(flow, in))
        .workflow(PARENT, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, in) -> parentBody.get().run(flow, in))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows));

    private FlowTester tester;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
    }

    @Test
    void parentStartsAndAwaitsChildAcrossSignalAndRecordsLineage() throws Exception {
        AtomicInteger childActivations = new AtomicInteger();
        childBody.set((flow, input) -> {
            childActivations.incrementAndGet();
            String token = flow.await(GO);
            return input + ":" + token;
        });
        parentBody.set((flow, input) -> {
            ChildHandle<String> child = flow.startChild(CHILD, input);
            String childResult = flow.awaitChild(child);
            return "parent(" + childResult + ")";
        });

        RunHandle<String> parent = flows.start(PARENT, "p-1", "hello");
        tester.drive(parent);
        assertThat(parent.status()).isEqualTo(RunStatus.WAITING);

        List<FlowAdmin.RunInfo> children = flows.admin().children(parent.id());
        assertThat(children).hasSize(1);
        UUID childId = children.getFirst().id();
        assertThat(children.getFirst().parentRunId()).isEqualTo(parent.id());
        assertThat(children.getFirst().status()).isEqualTo(RunStatus.WAITING);

        flows.signal(childId, GO, "world");
        tester.drive(parent);

        assertThat(parent.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(parent.await(Duration.ofSeconds(1))).isEqualTo("parent(hello:world)");
        assertThat(childActivations.get()).isEqualTo(2);
    }

    @Test
    void awaitChildThrowsOnFailureAndAwaitChildOutcomeReturnsFailed() throws Exception {
        childBody.set((flow, input) -> {
            throw new IllegalStateException("boom:" + input);
        });
        parentBody.set((flow, input) -> flow.runChild(CHILD, input));

        RunHandle<String> failing = flows.start(PARENT, "fail-1", "x");
        tester.drive(failing);
        assertThat(failing.status()).isEqualTo(RunStatus.FAILED);
        assertThatThrownBy(() -> failing.await(Duration.ofSeconds(1)))
            .isInstanceOf(FlowFailedException.class);

        parentBody.set((flow, input) -> {
            ChildHandle<String> child = flow.startChild(CHILD, input);
            RunOutcome<String> outcome = flow.awaitChildOutcome(child);
            return switch (outcome) {
                case RunOutcome.Failed<String> f -> "handled:" + f.error().message();
                default -> "unexpected:" + outcome;
            };
        });

        RunHandle<String> inspected = flows.start(PARENT, "inspect-1", "y");
        tester.drive(inspected);
        assertThat(inspected.await(Duration.ofSeconds(1))).isEqualTo("handled:boom:y");
    }

    @Test
    void awaitAnySupportsWaitChild() throws Exception {
        childBody.set((flow, input) -> {
            String sig = flow.await(GO);
            return input + "=" + sig;
        });
        parentBody.set((flow, input) -> {
            ChildHandle<String> c1 = flow.startChild(CHILD, "first", ChildOptions.withKey("c1-" + input));
            ChildHandle<String> c2 = flow.startChild(CHILD, "second", ChildOptions.withKey("c2-" + input));
            WaitResult win = flow.awaitAny(Wait.child(c1), Wait.child(c2), Wait.timer(Duration.ofMinutes(5)));
            return switch (win) {
                case WaitResult.ChildFinished cf when cf.is(c2) -> {
                    RunOutcome<String> out = cf.outcome(c2);
                    yield "c2-won:" + ((RunOutcome.Completed<String>) out).output();
                }
                case WaitResult.ChildFinished cf -> "other-child:" + cf.handle().businessKey();
                case WaitResult.Signalled _ -> "signal";
                case WaitResult.TimedOut _ -> "timeout";
            };
        });

        RunHandle<String> parent = flows.start(PARENT, "race-1", "r1");
        tester.drive(parent);
        assertThat(parent.status()).isEqualTo(RunStatus.WAITING);

        RunHandle<String> c2 = flows.run(CHILD, "c2-r1").orElseThrow();
        flows.signal(c2.id(), GO, "fast");
        tester.drive(parent);

        assertThat(parent.await(Duration.ofSeconds(1))).isEqualTo("c2-won:second=fast");
    }

    @Test
    void cancelPropagatesToPropagatingChildrenAndSkipsAbandonedChildren() throws Exception {
        childBody.set((flow, input) -> {
            String sig = flow.await(GO);
            return input + ":" + sig;
        });
        parentBody.set((flow, input) -> {
            ChildHandle<String> prop = flow.startChild(CHILD, "prop",
                ChildOptions.builder().businessKey("prop-" + input).onParentCancel(OnParentCancel.PROPAGATE).build());
            ChildHandle<String> aband = flow.startChild(CHILD, "aband",
                ChildOptions.builder().businessKey("aband-" + input).onParentCancel(OnParentCancel.ABANDON).build());
            flow.awaitChild(prop);
            flow.awaitChild(aband);
            return "done";
        });

        RunHandle<String> parent = flows.start(PARENT, "cp-1", "k1");
        tester.drive(parent);

        RunHandle<String> prop = flows.run(CHILD, "prop-k1").orElseThrow();
        RunHandle<String> aband = flows.run(CHILD, "aband-k1").orElseThrow();
        assertThat(prop.status()).isEqualTo(RunStatus.WAITING);
        assertThat(aband.status()).isEqualTo(RunStatus.WAITING);

        assertThat(flows.cancel(parent.id(), "parent aborted")).isTrue();
        tester.drive(parent);
        tester.drive(prop);

        assertThat(parent.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(prop.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(aband.status()).isEqualTo(RunStatus.WAITING);

        flows.signal(aband.id(), GO, "still-alive");
        tester.drive(aband);
        assertThat(aband.await(Duration.ofSeconds(1))).isEqualTo("aband:still-alive");
    }

    @Test
    void childWorkflowSurvivesCrashAfterEachStep() throws Exception {
        AtomicInteger childExecs = new AtomicInteger();
        childBody.set((flow, s) -> flow.step("double", () -> {
            childExecs.incrementAndGet();
            return s + s;
        }));
        parentBody.set((flow, s) -> {
            String a = flow.runChild(CHILD, s);
            return flow.runChild(CHILD, a);
        });

        String result = tester.crashAfterEachStep(PARENT, "crash-child-1", "x");
        assertThat(result).isEqualTo("xxxx");
        assertThat(childExecs.get()).isEqualTo(2);
    }
}
