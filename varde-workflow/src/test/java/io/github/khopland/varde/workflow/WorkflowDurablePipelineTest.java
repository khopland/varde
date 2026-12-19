package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end tests for Varde Workflow's batch-capable durable pipeline engine. */
final class WorkflowDurablePipelineTest {

    record OrderReq(String orderId, String customerId, int cents) {}
    record Customer(String id, String tier) {}
    record Charge(String chargeId, int cents) {}
    record Receipt(String orderId, String chargeId, String tier) {}
    record Stage(String status) {}
    record Approval(String approver, boolean ok) {}
    record FraudResult(boolean clean) {}

    interface OrderFlow extends WorkflowSpec<OrderReq, Receipt> {}
    interface FraudCheckFlow extends WorkflowSpec<OrderReq, FraudResult> {}
    interface BatchWaveFlow extends WorkflowSpec<String, String> {}
    interface SagaFlow extends WorkflowSpec<String, String> {}
    interface SignalFlow extends WorkflowSpec<String, String> {}
    interface ParallelFlow extends WorkflowSpec<List<String>, String> {}
    interface ContinueFlow extends WorkflowSpec<Integer, Integer> {}
    interface OrderNotifiedTopic extends TopicSpec<Receipt> {}

    private final AtomicInteger batchLookupCalls = new AtomicInteger();
    private final AtomicInteger waveStep2Calls = new AtomicInteger();
    private final AtomicInteger chargeAttempts = new AtomicInteger();
    private final List<String> sagaLog = new CopyOnWriteArrayList<>();
    private final List<Receipt> notifiedReceipts = new CopyOnWriteArrayList<>();

    private final WorkflowHandler<OrderReq, Receipt> orderHandler = Workflow.forSpec(OrderFlow.class)
        .configure(opts -> opts.batchSize(10).retention(Duration.ofDays(7)))
        .publish(new Stage("LOADING"))
        .stepBatch("load-customers", Customer.class, (runs, _) -> {
            batchLookupCalls.incrementAndGet();
            Map<UUID, Customer> out = new HashMap<>();
            for (Workflow.Run<OrderReq> r : runs) {
                OrderReq req = r.input();
                out.put(r.id(), new Customer(req.customerId(), "GOLD"));
            }
            return out;
        })
        .publish(new Stage("CHARGING"))
        .stepConcurrent("charge", Charge.class, (run, _) -> {
            chargeAttempts.incrementAndGet();
            return new Charge("chg-" + run.input().orderId(), run.input().cents());
        })
        .child("fraud", FraudCheckFlow.class, (run, _) -> run.input())
        .sleep("cooldown", Duration.ofHours(1))
        .transactBatch("mark-paid", Receipt.class, (conn, runs, ctx) -> {
            // Verify connection is usable inside the checkpoint transaction
            try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT 1")) {
                assertThat(rs.next()).isTrue();
            }
            Map<UUID, Receipt> out = new HashMap<>();
            for (Workflow.Run<OrderReq> r : runs) {
                Charge c = ctx.require(r, Charge.class);
                Customer cust = ctx.require(r, Customer.class);
                out.put(r.id(), new Receipt(r.input().orderId(), c.chargeId(), cust.tier()));
            }
            return out;
        })
        .sameKey("notify", OrderNotifiedTopic.class, (run, ctx) -> ctx.require(run, Receipt.class))
        .publish(new Stage("DONE"))
        .returns(Receipt.class);

    private final WorkflowHandler<OrderReq, FraudResult> fraudHandler = Workflow.forSpec(FraudCheckFlow.class)
        .step("score", FraudResult.class, (_, _) -> new FraudResult(true))
        .returns(FraudResult.class);

    private final WorkflowHandler<String, String> batchWaveHandler = Workflow.forSpec(BatchWaveFlow.class)
        .configure(opts -> opts.batchSize(10))
        .when("slow-path", (run, _) -> run.input().startsWith("slow"),
            b -> b.sleep("wait-first", Duration.ofMinutes(10)))
        .stepBatch("coalesced-step", String.class, (runs, _) -> {
            waveStep2Calls.incrementAndGet();
            return runs.stream().collect(Collectors.toMap(
                Workflow.Run::id, r -> r.input() + ":batch=" + runs.size()));
        })
        .returns(String.class);

    private final WorkflowHandler<String, String> sagaHandler = Workflow.forSpec(SagaFlow.class)
        .configure(opts -> opts.retryPolicy(RetryPolicy.standard().attempts(1)))
        .step("reserve", String.class, (run, _) -> {
            sagaLog.add("reserve:" + run.input());
            return "res-" + run.input();
        }).compensate("undo-reserve", (run, _) -> sagaLog.add("undo-reserve:" + run.input()))
        .step("charge", String.class, (run, _) -> {
            sagaLog.add("charge:" + run.input());
            return "chg-" + run.input();
        }).compensate("undo-charge", (run, _) -> sagaLog.add("undo-charge:" + run.input()))
        .doStep("ship", (run, _) -> {
            sagaLog.add("ship:" + run.input());
            throw new IllegalStateException("carrier down");
        })
        .returns(String.class);

    private final WorkflowHandler<String, String> signalHandler = Workflow.forSpec(SignalFlow.class)
        .await("approval", Approval.class, Duration.ofHours(2))
            .where(Approval.class, (_, sig) -> sig != null && sig.ok())
            .onTimeout((_, _) -> WorkflowDecision.complete("TIMED_OUT"))
        .returns((run, ctx) -> "APPROVED:" + ctx.require(run, Approval.class).approver());

    private final WorkflowHandler<List<String>, String> parallelHandler = Workflow.forSpec(ParallelFlow.class)
        .parallel("both",
            b -> b.step("left", Workflow.Key.of("left", String.class), (_, _) -> "L"),
            b -> b.step("right", Workflow.Key.of("right", String.class), (_, _) -> "R")
        )
        .forEachParallel("items", (run, _) -> run.input(), String.class,
            b -> b.doStep("process-item", (run, ctx) -> {
                String item = ctx.require(run, String.class);
                sagaLog.add("item:" + item);
            }))
        .returns((run, ctx) -> ctx.require(run, Workflow.Key.of("left", String.class))
            + "+" + ctx.require(run, Workflow.Key.of("right", String.class)));

    private final WorkflowHandler<Integer, Integer> continueHandler = Workflow.forSpec(ContinueFlow.class)
        .with("check", (run, _) -> {
            int n = run.input();
            if (n >= 3) {
                return WorkflowDecision.complete(n);
            }
            return WorkflowDecision.continueAsNew(n + 1);
        })
        .build();

    private final VardeWorkflows workflows = VardeWorkflows.of(WorkflowHandlers.of(
        orderHandler, fraudHandler, batchWaveHandler, sagaHandler, signalHandler, parallelHandler, continueHandler
    ));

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
    void batchOrderWorkflowRunsEndToEndWithBulkStepsChildSleepAndTaskPush() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        List<RunHandle<Receipt>> runs = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            runs.add(tester.start(OrderFlow.class, "ord-" + i, new OrderReq("ord-" + i, "cust-" + i, 100 * (i + 1))));
        }

        // First drive: runs execute load-customers in batches (fewer calls than runs), charge, spawn fraud child, sleep
        tester.driveAll();
        assertThat(batchLookupCalls.get()).isGreaterThan(0).isLessThan(12);
        assertThat(runs.getFirst().query(Stage.class)).contains(new Stage("CHARGING"));

        // Advance past 1h sleep and finish all runs
        tester.advance(Duration.ofHours(2));
        tester.driveAll();

        for (int i = 0; i < 12; i++) {
            RunHandle<Receipt> r = runs.get(i);
            assertThat(r.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(r.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-" + i, "chg-ord-" + i, "GOLD")));
            assertThat(r.query(Stage.class)).contains(new Stage("DONE"));
        }

        // Verify follow-up task push committed for all orders
        ext.tester().drain(OrderNotifiedTopic.class);
        assertThat(notifiedReceipts).hasSize(12);
    }

    @Test
    void waveCoalescingMergesWakingRunsWithNewlyStartedRuns() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        List<RunHandle<String>> slow = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            slow.add(tester.start(BatchWaveFlow.class, "s" + i, "slow-" + i));
        }
        tester.driveAll();
        assertThat(slow).allSatisfy(r -> assertThat(r.status()).isEqualTo(RunStatus.WAITING));
        assertThat(waveStep2Calls.get()).isZero();

        // Advance 10m so slow runs become due, AND start 6 fast runs at the same time
        tester.advance(Duration.ofMinutes(11));
        List<RunHandle<String>> fast = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            fast.add(tester.start(BatchWaveFlow.class, "f" + i, "fast-" + i));
        }

        // Waking slow runs coalesce with newly started fast runs in shared batches
        tester.driveAll();
        assertThat(slow).allSatisfy(r -> assertThat(r.status()).isEqualTo(RunStatus.COMPLETED));
        assertThat(fast).allSatisfy(r -> assertThat(r.status()).isEqualTo(RunStatus.COMPLETED));
        assertThat(waveStep2Calls.get()).isLessThan(12);
        assertThat(slow).anySatisfy(r -> {
            String out = ((RunOutcome.Completed<String>) r.outcome().orElseThrow()).output();
            int batchSize = Integer.parseInt(out.substring(out.indexOf("batch=") + 6));
            assertThat(batchSize).isGreaterThan(1);
        });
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
        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        assertThat(sagaLog).containsExactly("reserve:X", "charge:X", "ship:X", "undo-charge:X", "undo-reserve:X");
    }

    @Test
    void signalFilterAndTimeoutWork() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> approved = tester.start(SignalFlow.class, "sig-ok", "1");
        assertThat(tester.drive(approved)).isEqualTo(RunStatus.WAITING);
        // Non-matching signal stays ignored
        approved.signal(new Approval("bob", false));
        assertThat(tester.drive(approved)).isEqualTo(RunStatus.WAITING);
        // Matching signal completes
        approved.signal(new Approval("alice", true));
        assertThat(tester.runToEnd(approved)).isEqualTo(new RunOutcome.Completed<>("APPROVED:alice"));

        RunHandle<String> expired = tester.start(SignalFlow.class, "sig-timeout", "2");
        assertThat(tester.runToEnd(expired)).isEqualTo(new RunOutcome.Completed<>("TIMED_OUT"));
    }

    @Test
    void parallelAndForEachParallelAndContinueAsNewWork() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> pRun = tester.start(ParallelFlow.class, "par-1", List.of("a", "b", "c"));
        assertThat(tester.runToEnd(pRun)).isEqualTo(new RunOutcome.Completed<>("L+R"));
        assertThat(sagaLog).containsExactlyInAnyOrder("item:a", "item:b", "item:c");

        RunHandle<Integer> cRun = tester.start(ContinueFlow.class, "cont-1", 0);
        assertThat(tester.runToEnd(cRun)).isEqualTo(new RunOutcome.Completed<>(3));
    }

    @Test
    void adminStepGraphAndResetToStepWork() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        WorkflowAdmin admin = workflows.admin();
        assertThat(admin.stepGraph("order-flow")).isPresent();
        assertThat(admin.stepGraph("order-flow").orElseThrow())
            .extracting(StepDescriptor::name)
            .contains("load-customers", "charge", "fraud", "cooldown", "mark-paid", "notify");

        RunHandle<String> run = tester.start(SagaFlow.class, "reset-1", "R");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(admin.resetToStep(run.id(), "charge")).isTrue();
        assertThat(run.status()).isEqualTo(RunStatus.RUNNING);
    }
}
