package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class FlowObserverAndTxClientTest {

    @VardeName("ping-sig")
    record PingSignal(String value) {}

    @VardeName("observed-wf")
    interface ObservedWorkflow extends WorkflowSpec<String, String> {}

    private final List<String> events = new CopyOnWriteArrayList<>();

    private final FlowObserver observer = new FlowObserver() {
        @Override
        public Scope openActivationScope(String workflow, UUID runId, long activation) {
            events.add("act-open:" + workflow + ":" + activation);
            return () -> events.add("act-close:" + workflow + ":" + activation);
        }

        @Override
        public void onActivationCompleted(String workflow, UUID runId, long activation, ActivationOutcome outcome, long durationNanos) {
            events.add("act-done:" + workflow + ":" + outcome);
        }

        @Override
        public Scope openStepScope(String workflow, UUID runId, String stepName) {
            events.add("step-open:" + stepName);
            return () -> events.add("step-close:" + stepName);
        }

        @Override
        public void onStepCompleted(String workflow, UUID runId, String stepName, StepOutcome outcome, long durationNanos) {
            events.add("step-done:" + stepName + ":" + outcome);
        }
    };

    private final VardeFlows flows = VardeFlows.builder()
        .observer(observer)
        .handler(new ObservedWorkflowHandler())
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())))
        .configure(flows);

    private final class ObservedWorkflowHandler implements ObservedWorkflow, WorkflowHandler<String, String> {
        @Override
        public String run(Flow flow, String input) throws Exception {
            String first = flow.step("first", () -> input + "-1");
            PingSignal sig = flow.await(PingSignal.class, Duration.ofMinutes(5)).orElse(null);
            return sig == null ? first + "-timeout" : first + "-" + sig.value();
        }
    }

    @Test
    void observerReceivesActivationStepAndReplayLifecycle() {
        FlowTester tester = FlowTester.of(flows, ext.tester());

        RunHandle<String> run = flows.start(ObservedWorkflow.class, "obs-1", "hi");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        assertThat(events).contains(
            "act-open:observed-wf:1",
            "step-open:first",
            "step-close:first",
            "step-done:first:SUCCEEDED",
            "act-done:observed-wf:PARKED",
            "act-close:observed-wf:1"
        );

        events.clear();
        flows.signal(run.id(), new PingSignal("ok"));
        RunOutcome<String> outcome = tester.runToEnd(run);
        assertThat(outcome).isInstanceOf(RunOutcome.Completed.class);
        assertThat(((RunOutcome.Completed<String>) outcome).output()).isEqualTo("hi-1-ok");

        assertThat(events).contains(
            "act-open:observed-wf:2",
            "step-done:first:REPLAYED",
            "act-done:observed-wf:COMPLETED",
            "act-close:observed-wf:2"
        );
        assertThat(events).doesNotContain("step-open:first");
    }

    @Test
    void txClientSupportsStartOrSignalSignalByKeyAndCancelByKey() throws Exception {
        FlowTester tester = FlowTester.of(flows, ext.tester());

        // 1. startOrSignal on caller's JDBC connection
        RunHandle<String> run1;
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            VardeFlows.TxClient tx = flows.on(conn);
            run1 = tx.startOrSignal(ObservedWorkflow.class, "tx-1", "a", new PingSignal("from-tx"));
            conn.commit();
            tx.afterCommit();
        }
        RunOutcome<String> outcome1 = tester.runToEnd(run1);
        assertThat(outcome1).isInstanceOf(RunOutcome.Completed.class);
        assertThat(((RunOutcome.Completed<String>) outcome1).output()).isEqualTo("a-1-from-tx");

        // 2. signal(workflow, businessKey, payload) on caller's JDBC connection
        RunHandle<String> run2 = flows.start(ObservedWorkflow.class, "tx-2", "b");
        assertThat(tester.drive(run2)).isEqualTo(RunStatus.WAITING);
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            VardeFlows.TxClient tx = flows.on(conn);
            SignalDelivery delivery = tx.signal(ObservedWorkflow.class, "tx-2", new PingSignal("by-key"));
            assertThat(delivery).isEqualTo(SignalDelivery.DELIVERED);
            conn.commit();
            tx.afterCommit();
        }
        RunOutcome<String> outcome2 = tester.runToEnd(run2);
        assertThat(((RunOutcome.Completed<String>) outcome2).output()).isEqualTo("b-1-by-key");

        // 3. cancel(workflow, businessKey, reason) on caller's JDBC connection
        RunHandle<String> run3 = flows.start(ObservedWorkflow.class, "tx-3", "c");
        assertThat(tester.drive(run3)).isEqualTo(RunStatus.WAITING);
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            VardeFlows.TxClient tx = flows.on(conn);
            assertThat(tx.cancel(ObservedWorkflow.class, "tx-3", "operator")).isTrue();
            conn.commit();
            tx.afterCommit();
        }
        RunOutcome<String> outcome3 = tester.runToEnd(run3);
        assertThat(outcome3).isInstanceOf(RunOutcome.Cancelled.class);
    }
}
