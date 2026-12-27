package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Whole workflows, from their start to their result. */
final class WorkflowEndToEndTest {

    record OrderReq(String orderId, String customerId, int cents) {}
    record Customer(String id, String tier) {}
    record Charge(String chargeId, int cents) {}
    record Receipt(String orderId, String chargeId, String tier) {}
    record Stage(String status) {}
    record Approval(String approver, boolean ok) {}
    record FraudResult(boolean clean) {}

    interface OrderFlow extends WorkflowSpec<OrderReq, Receipt> {}
    interface FraudCheckFlow extends WorkflowSpec<OrderReq, FraudResult> {}
    interface SagaFlow extends WorkflowSpec<String, String> {}
    interface SignalFlow extends WorkflowSpec<String, String> {}
    interface ParallelFlow extends WorkflowSpec<List<String>, String> {}
    interface ContinueFlow extends WorkflowSpec<Integer, Integer> {}
    interface OrderNotifiedTopic extends TopicSpec<Receipt> {}

    private final AtomicInteger chargeAttempts = new AtomicInteger();
    private final List<String> sagaLog = new CopyOnWriteArrayList<>();
    private final List<Receipt> notifiedReceipts = new CopyOnWriteArrayList<>();

    private final VardeWorkflows workflows = VardeWorkflows.of(
        Workflow.forSpec(OrderFlow.class)
            .configure(opts -> opts.batchSize(10).retention(Duration.ofDays(7)))
            .method((order, flow) -> {
                flow.publish(new Stage("LOADING"));
                Customer customer = flow.step("load-customer", () -> new Customer(order.customerId(), "GOLD"));
                flow.publish(new Stage("CHARGING"));
                Charge charge = flow.step("charge", () -> {
                    chargeAttempts.incrementAndGet();
                    return new Charge("chg-" + order.orderId(), order.cents());
                });
                flow.child("fraud", FraudCheckFlow.class, order);
                flow.sleep("cooldown", Duration.ofHours(1));
                Receipt receipt = flow.transact("mark-paid", conn -> {
                    // The connection is usable inside the transaction that records the step
                    try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT 1")) {
                        assertThat(rs.next()).isTrue();
                    }
                    return new Receipt(order.orderId(), charge.chargeId(), customer.tier());
                });
                flow.push("notify", TaskDraft.of(OrderNotifiedTopic.class, flow.businessKey(), receipt));
                flow.publish(new Stage("DONE"));
                return receipt;
            }),
        Workflow.forSpec(FraudCheckFlow.class)
            .method((_, flow) -> flow.step("score", () -> new FraudResult(true))),
        Workflow.forSpec(SagaFlow.class)
            .configure(opts -> opts.retryPolicy(RetryPolicy.standard().attempts(1)))
            .method((input, flow) -> {
                for (String step : List.of("reserve", "charge")) {
                    flow.step(step, () -> sagaLog.add(step + ":" + input));
                    flow.compensate("undo-" + step, () -> sagaLog.add("undo-" + step + ":" + input));
                }
                flow.step("ship", () -> {
                    sagaLog.add("ship:" + input);
                    throw new IllegalStateException("carrier down");
                });
                return input;
            }),
        Workflow.forSpec(SignalFlow.class)
            .method((_, flow) -> switch (flow.awaitAny("approval",
                Wait.signalWhere(Approval.class, Approval::ok), Wait.timer(Duration.ofHours(2)))) {
                case WaitResult.Signalled signal -> "APPROVED:" + signal.payload(Approval.class).approver();
                case WaitResult.TimedOut _ -> "TIMED_OUT";
            }),
        Workflow.forSpec(ParallelFlow.class)
            .method((items, flow) -> {
                Flow.Fork<String> left = flow.fork("left", branch -> branch.step("work", () -> "L"));
                Flow.Fork<String> right = flow.fork("right", branch -> branch.step("work", () -> "R"));
                String both = left.join() + "+" + right.join();
                flow.forEachParallel("items", items, (branch, item) ->
                    branch.step("process-item", () -> sagaLog.add("item:" + item)));
                return both;
            }),
        Workflow.forSpec(ContinueFlow.class)
            .method((n, flow) -> {
                if (n >= 3) {
                    return n;
                }
                throw flow.continueAsNew(n + 1);
            }));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .handler(TopicHandler.forTopic(OrderNotifiedTopic.class, task -> {
                notifiedReceipts.add(task.payload());
                return Decision.success();
            }))
            .configure(workflows));

    @Test
    void ordersRunEndToEndWithAChildASleepAndATaskPush() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        List<RunHandle<Receipt>> runs = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            runs.add(tester.start(OrderFlow.class, "ord-" + i, new OrderReq("ord-" + i, "cust-" + i, 100 * (i + 1))));
        }

        // Runs load the customer, charge, wait for the fraud check, and sleep
        tester.driveAll();
        WorkflowAssertions.assertThat(runs.getFirst()).publishedState(Stage.class, new Stage("CHARGING"));

        // Advance past 1h sleep and finish all runs
        tester.advance(Duration.ofHours(2));
        tester.driveAll();

        for (int i = 0; i < 12; i++) {
            WorkflowAssertions.assertThat(runs.get(i))
                .completedWith(new Receipt("ord-" + i, "chg-ord-" + i, "GOLD"))
                .publishedState(Stage.class, new Stage("DONE"));
        }

        // Verify follow-up task push committed for all orders
        ext.tester().drain(OrderNotifiedTopic.class);
        assertThat(notifiedReceipts).hasSize(12);
    }

    @Test
    void crashAfterEachStepNeverReRunsCompletedSteps() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        int before = chargeAttempts.get();
        Receipt receipt = tester.crashAfterEachStep(OrderFlow.class, "crash-1", new OrderReq("crash-1", "c1", 500));
        assertThat(receipt).isEqualTo(new Receipt("crash-1", "chg-crash-1", "GOLD"));
        assertThat(chargeAttempts.get() - before).isEqualTo(1);
    }

    @Test
    void sagaCompensatesInReverseOrderOnFailure() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(SagaFlow.class, "saga-1", "X");
        RunOutcome<String> outcome = tester.runToEnd(run);
        WorkflowAssertions.assertThat(outcome).failedWith(IllegalStateException.class, "carrier down");
        WorkflowAssertions.assertThat(run)
            .failedWith(IllegalStateException.class, "carrier down")
            .executedSteps("reserve", "charge")
            .compensated("undo-charge", "undo-reserve");
        assertThat(sagaLog).containsExactly("reserve:X", "charge:X", "ship:X", "undo-charge:X", "undo-reserve:X");
    }

    @Test
    void signalFilterAndTimeoutWork() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> approved = tester.start(SignalFlow.class, "sig-ok", "1");
        tester.drive(approved);
        WorkflowAssertions.assertThat(approved).isWaitingFor(Approval.class);
        // Non-matching signal stays ignored
        approved.signal(new Approval("bob", false));
        tester.drive(approved);
        WorkflowAssertions.assertThat(approved).isWaitingFor(Approval.class);
        // Matching signal completes
        approved.signal(new Approval("alice", true));
        WorkflowAssertions.assertThat(tester.runToEnd(approved)).completedWith("APPROVED:alice");

        RunHandle<String> expired = tester.start(SignalFlow.class, "sig-timeout", "2");
        WorkflowAssertions.assertThat(tester.runToEnd(expired)).completedWith("TIMED_OUT");
    }

    @Test
    void branchesLoopsAndContinueAsNewWork() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> pRun = tester.start(ParallelFlow.class, "par-1", List.of("a", "b", "c"));
        WorkflowAssertions.assertThat(tester.runToEnd(pRun)).completedWith("L+R");
        assertThat(sagaLog).containsExactlyInAnyOrder("item:a", "item:b", "item:c");

        RunHandle<Integer> cRun = tester.start(ContinueFlow.class, "cont-1", 0);
        WorkflowAssertions.assertThat(tester.runToEnd(cRun)).completedWith(3);
    }

    @Test
    void aFailedRunCanBeResetToAStep() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        WorkflowAdmin admin = workflows.admin();
        RunHandle<String> run = tester.start(SagaFlow.class, "reset-1", "R");
        WorkflowAssertions.assertThat(tester.runToEnd(run)).failedWith(IllegalStateException.class, "carrier down");
        assertThat(admin.resetToStep(run.id(), "charge")).isTrue();
        WorkflowAssertions.assertThat(run).isRunning();
    }
}
