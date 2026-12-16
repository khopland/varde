package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class WorkflowContinueAsNewTest {

    record CounterState(int count, int target, List<String> seen) {}

    private static final SignalRef<String> EVENT = SignalRef.of("event", String.class);
    private static final WorkflowRef<CounterState, List<String>> ENTITY =
        WorkflowRef.of("entity", io.github.khopland.varde.TypeRef.of(CounterState.class),
            new io.github.khopland.varde.TypeRef<List<String>>() {});
    private static final WorkflowRef<Integer, Integer> LOOP =
        WorkflowRef.of("loop", Integer.class, Integer.class);

    private final AtomicReference<WorkflowHandler<CounterState, List<String>>> entityBody =
        new AtomicReference<>((flow, in) -> in.seen());
    private final AtomicReference<WorkflowHandler<Integer, Integer>> loopBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(ENTITY, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, in) -> entityBody.get().run(flow, in))
        .workflow(LOOP, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, in) -> loopBody.get().run(flow, in))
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
    void advancesGenerationWithFreshJournalAndKeepsRunIdentity() {
        List<UUID> seenRunIds = Collections.synchronizedList(new ArrayList<>());
        loopBody.set((flow, n) -> {
            seenRunIds.add(flow.runId());
            int next = flow.step("inc", () -> n + 1);
            if (next < 4) {
                flow.continueAsNew(next);
            }
            return next;
        });

        RunHandle<Integer> run = flows.start(LOOP, "counter-1", 0);
        RunOutcome<Integer> outcome = tester.runToEnd(run);

        assertThat(outcome).isEqualTo(new RunOutcome.Completed<>(4));
        assertThat(seenRunIds).containsOnly(run.id()).hasSize(4);

        var details = flows.admin().run(run.id()).orElseThrow();
        assertThat(details.generation()).isEqualTo(3);
        assertThat(details.businessKey()).isEqualTo("counter-1");
        // Current generation (gen 3) only has its own single "inc" step!
        assertThat(flows.admin().journal(run.id())).hasSize(1);
    }

    @Test
    void preservesUnconsumedSignalsAcrossGenerations() {
        entityBody.set((flow, state) -> {
            if (state.count() >= state.target()) {
                return state.seen();
            }
            String sig = flow.await(EVENT);
            List<String> updated = new ArrayList<>(state.seen());
            updated.add(sig);
            flow.continueAsNew(new CounterState(state.count() + 1, state.target(), updated));
            return updated;
        });

        RunHandle<List<String>> run = flows.start(ENTITY, "ent-1", new CounterState(0, 3, List.of()));
        tester.drive(run);

        // Send all 3 signals before driving again; each generation consumes one and carries the rest over!
        flows.signal(run.id(), EVENT, "a");
        flows.signal(run.id(), EVENT, "b");
        flows.signal(run.id(), EVENT, "c");

        RunOutcome<List<String>> outcome = tester.runToEnd(run);
        assertThat(outcome).isEqualTo(new RunOutcome.Completed<>(List.of("a", "b", "c")));
        assertThat(flows.admin().run(run.id()).orElseThrow().generation()).isEqualTo(3);
    }

    @Test
    void rejectsContinueAsNewInsideParallelBranch() {
        loopBody.set((flow, n) -> {
            flow.all(List.of(f -> {
                f.continueAsNew(n + 1);
                return n;
            }));
            return n;
        });

        RunHandle<Integer> run = flows.start(LOOP, "bad-parallel", 0);
        RunOutcome<Integer> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        assertThat(((RunOutcome.Failed<Integer>) outcome).error().type())
            .isEqualTo(IllegalStateException.class.getName());
    }
}
