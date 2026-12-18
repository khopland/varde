package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class WorkflowContinueAsNewTest {

    record CounterState(int count, int target, List<String> seen) {}

    record Event(String value) {}

    @VardeName("entity")
    @FunctionalInterface
    interface EntityWorkflow extends WorkflowHandler<CounterState, List<String>> {}

    @VardeName("loop")
    @FunctionalInterface
    interface LoopWorkflow extends WorkflowHandler<Integer, Integer> {}

    private final AtomicReference<WorkflowHandler<CounterState, List<String>>> entityBody =
        new AtomicReference<>((flow, in) -> in.seen());
    private final AtomicReference<WorkflowHandler<Integer, Integer>> loopBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handler((EntityWorkflow) (flow, in) -> entityBody.get().run(flow, in))
        .handler((LoopWorkflow) (flow, in) -> loopBody.get().run(flow, in))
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

        RunHandle<Integer> run = flows.start(LoopWorkflow.class, "counter-1", 0);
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
            String sig = flow.await(Event.class).value();
            List<String> updated = new ArrayList<>(state.seen());
            updated.add(sig);
            flow.continueAsNew(new CounterState(state.count() + 1, state.target(), updated));
            return updated;
        });

        RunHandle<List<String>> run = flows.start(EntityWorkflow.class, "ent-1", new CounterState(0, 3, List.of()));
        tester.drive(run);

        // Send all 3 signals before driving again; each generation consumes one and carries the rest over!
        flows.signal(run.id(), new Event("a"));
        flows.signal(run.id(), new Event("b"));
        flows.signal(run.id(), new Event("c"));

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

        RunHandle<Integer> run = flows.start(LoopWorkflow.class, "bad-parallel", 0);
        RunOutcome<Integer> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        assertThat(((RunOutcome.Failed<Integer>) outcome).error().type())
            .isEqualTo(IllegalStateException.class.getName());
    }

    @Test
    void dropsTheJournalAndConsumedSignalsOfEarlierGenerations() throws Exception {
        entityBody.set((flow, state) -> {
            String sig = flow.await(Event.class).value();
            List<String> updated = new ArrayList<>(state.seen());
            updated.add(sig);
            if (updated.size() < state.target()) {
                flow.continueAsNew(new CounterState(state.count() + 1, state.target(), updated));
            }
            return updated;
        });

        RunHandle<List<String>> run = flows.start(EntityWorkflow.class, "pruned", new CounterState(0, 3, List.of()));
        run.signal(new Event("a"));
        run.signal(Event.class, new Event("b"), "b-key");
        tester.drive(run);
        assertThat(flows.admin().run(run.id()).orElseThrow().generation()).isEqualTo(2);
        assertThat(count("SELECT count(*) FROM varde.flow_event WHERE generation < 2")).isZero();
        assertThat(flows.admin().signals(run.id())).extracting(FlowAdmin.SignalInfo::dedupKey).containsExactly("b-key");

        // the key is still known, so a late redelivery of "b" is not taken for a new signal
        assertThat(run.signal(Event.class, new Event("b"), "b-key")).isEqualTo(SignalDelivery.DUPLICATE);
        run.signal(new Event("c"));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(List.of("a", "b", "c")));
    }

    @Test
    void idempotencyKeysDifferBetweenGenerations() {
        List<String> keys = Collections.synchronizedList(new ArrayList<>());
        loopBody.set((flow, n) -> {
            flow.callVoid("charge", keys::add);
            flow.all(List.of(b -> b.call("charge-in-branch", key -> {
                keys.add(key);
                return "";
            })));
            if (n == 0) {
                flow.continueAsNew(1);
            }
            return n;
        });

        RunHandle<Integer> run = flows.start(LoopWorkflow.class, "keys", 0);
        tester.runToEnd(run);
        String prefix = "loop/" + run.id();
        assertThat(keys).containsExactly(prefix + "/1", prefix + "/2/0/1", prefix + "/g1/1", prefix + "/g1/2/0/1");
    }

    @Test
    void continuesThoughTheGenerationsLastCommitWasLost() {
        AtomicInteger steps = new AtomicInteger();
        loopBody.set((flow, n) -> {
            int next = flow.step("inc", () -> {
                steps.incrementAndGet();
                return n + 1;
            });
            if (next < 3) {
                flow.continueAsNew(next);
            }
            return next;
        });

        ext.tester().deliverTwice("flow.loop");
        RunHandle<Integer> run = flows.start(LoopWorkflow.class, "lost-commit", 0);
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(3));
        assertThat(steps.get()).isEqualTo(3);
    }

    private long count(String query) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(query)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
