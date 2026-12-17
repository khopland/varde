package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowHandleAndBridgingTest {

    record Order(String id, long cents) {}

    record Receipt(String orderId, String status) {}

    record ShipmentRequest(String orderId, String destination) {}

    record ShipmentDone(String trackingId) {}

    record Approval(String by) {}

    @VardeName("pre-start-orders")
    @FunctionalInterface
    interface PreStartOrdersWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("late-orders")
    @FunctionalInterface
    interface LateOrdersWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("unregistered-orders")
    interface UnregisteredOrdersWorkflow extends WorkflowSpec<Order, Receipt> {}

    @VardeName("orders")
    @FunctionalInterface
    interface OrdersWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("audit-orders")
    @FunctionalInterface
    interface AuditOrdersWorkflow extends VoidWorkflowHandler<Order> {}

    @VardeName("overridden-orders")
    static final class OverriddenOrdersWorkflow implements WorkflowHandler<Order, Receipt> {
        private final AtomicInteger attempts;

        OverriddenOrdersWorkflow(AtomicInteger attempts) {
            this.attempts = attempts;
        }

        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.standard()).version(1).retention(Duration.ofDays(10));
        }

        @Override
        public Receipt run(Flow flow, Order order) {
            attempts.incrementAndGet();
            if (order.cents() < 0) {
                throw new IllegalStateException("negative amount");
            }
            return new Receipt(order.id(), "v" + flow.workflowVersion());
        }
    }

    @VardeName("order-fulfillment")
    @FunctionalInterface
    interface OrderFulfillmentWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("process-order")
    @FunctionalInterface
    interface ProcessOrderWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("explicit-order")
    @FunctionalInterface
    interface ExplicitOrderWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("checkout")
    @FunctionalInterface
    interface CheckoutWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("order-roundtrip")
    @FunctionalInterface
    interface OrderRoundTripWorkflow extends WorkflowHandler<Order, Receipt> {}

    @VardeName("order-intake")
    @FunctionalInterface
    interface OrderIntakeTopic extends TopicHandler<Order> {}

    @VardeName("order-batch")
    @FunctionalInterface
    interface OrderBatchTopic extends BatchTopicHandler<Order> {}

    @VardeName("shipments")
    @FunctionalInterface
    interface ShipmentsTopic extends TopicHandler<ShipmentRequest> {}

    @VardeName("audit-keys")
    @FunctionalInterface
    interface AuditKeysTopic extends KeyTopicHandler {}

    @VardeName("notifications")
    @FunctionalInterface
    interface NotificationsTopic extends TopicHandler<Order> {}

    @VardeName("shipments-rt")
    @FunctionalInterface
    interface ShipmentsRoundTripTopic extends TopicHandler<ShipmentRequest> {}

    private final AtomicReference<String> auditSeen = new AtomicReference<>();
    private final AtomicInteger overriddenAttempts = new AtomicInteger();
    private final AtomicInteger intakeAttempts = new AtomicInteger();
    private final AtomicLong intakeTaskId = new AtomicLong();
    private final AtomicInteger shipmentCount = new AtomicInteger();
    private final AtomicInteger auditCount = new AtomicInteger();
    private final AtomicInteger notificationCount = new AtomicInteger();

    private final VardeFlows flows = VardeFlows.builder()
        .handler((OrdersWorkflow) (flow, order) -> {
            Approval approval = flow.await(Approval.class);
            return new Receipt(order.id(), "approved:" + approval.by());
        })
        .handler((AuditOrdersWorkflow) (flow, order) -> auditSeen.set(order.id()))
        .overrideWorkflowOptions(AuditOrdersWorkflow.class, o -> o.retention(Duration.ofHours(1)))
        .handler(new OverriddenOrdersWorkflow(overriddenAttempts))
        .overrideWorkflowOptions(OverriddenOrdersWorkflow.class, o -> o
            .retryPolicy(RetryPolicy.none())
            .version(7))
        .handler((OrderFulfillmentWorkflow) (flow, order) ->
            new Receipt(order.id(), "fulfilled:" + order.cents()))
        .handler((ProcessOrderWorkflow) (flow, order) -> new Receipt(order.id(), "via-batch"))
        .handler((ExplicitOrderWorkflow) (flow, order) -> new Receipt(order.id(), "via-from"))
        .handler((CheckoutWorkflow) (flow, order) -> {
            PushResult r1 = flow.push(ShipmentsTopic.class, order.id(), new ShipmentRequest(order.id(), "Oslo"));
            PushResult r2 = flow.push(AuditKeysTopic.class, order.id());
            PushResult r3 = flow.push(this.ext.varde().topic(NotificationsTopic.class), order.id(), order);
            return new Receipt(order.id(), r1.status() + ":" + r2.status() + ":" + r3.status());
        })
        .handler((OrderRoundTripWorkflow) (flow, order) -> {
            flow.push(ShipmentsRoundTripTopic.class, order.id(), new ShipmentRequest(order.id(), "Bergen"));
            ShipmentDone done = flow.await(ShipmentDone.class);
            return new Receipt(order.id(), done.trackingId());
        })
        .build();

    private Workflow<Order, Receipt> preStartWorkflow;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> {
            Workflow<Order, Receipt> fulfillment = flows.workflow(OrderFulfillmentWorkflow.class);
            Workflow<Order, Receipt> processOrder = flows.workflow(ProcessOrderWorkflow.class);
            Workflow<Order, Receipt> explicitOrder = flows.workflow(ExplicitOrderWorkflow.class);
            Workflow<Order, Receipt> roundTrip = flows.workflow(OrderRoundTripWorkflow.class);

            b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
                .configure(flows)
                .handler((OrderIntakeTopic) task -> {
                    Order order = task.payload();
                    intakeTaskId.set(task.id());
                    // Ambient TopicScope-aware start
                    fulfillment.start(order.id(), order);
                    if (intakeAttempts.incrementAndGet() == 1 && "fail-me".equals(order.id())) {
                        throw new RuntimeException("boom after staging workflow start");
                    }
                    return Decision.success();
                })
                .overrideTopicOptions(OrderIntakeTopic.class, o -> o.retryPolicy(RetryPolicy.none()))
                .handler((OrderBatchTopic) tasks -> {
                    Map<Long, Decision> out = new LinkedHashMap<>();
                    for (var task : tasks) {
                        TopicScope.run(task, () -> {
                            Order order = task.payload();
                            // sameKey uses task.identifier()
                            processOrder.sameKey(order);
                            // explicit from(task) escape hatch
                            explicitOrder.from(task).start(order.id(), order);
                            out.put(task.id(), Decision.success());
                        });
                    }
                    return out;
                })
                .handler((ShipmentsTopic) task -> {
                    shipmentCount.incrementAndGet();
                    return Decision.success();
                })
                .handler((AuditKeysTopic) key -> {
                    auditCount.incrementAndGet();
                    return Decision.success();
                })
                .handler((NotificationsTopic) task -> {
                    notificationCount.incrementAndGet();
                    return Decision.success();
                })
                .handler((ShipmentsRoundTripTopic) task -> {
                    ShipmentRequest req = task.payload();
                    // Stage signal onto the task commit so it commits atomically with the task
                    roundTrip.from(task).signal(req.orderId(), new ShipmentDone("TRK-" + req.orderId()));
                    return Decision.success();
                });

            // Registered via flows.register(...) between configure(flows) and varde.start()
            flows.register((PreStartOrdersWorkflow) (flow, order) ->
                new Receipt(order.id(), "pre-registered:" + order.cents()));
            preStartWorkflow = flows.workflow(PreStartOrdersWorkflow.class);
        });

    private FlowTester tester;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
    }

    // ---------------------------------------------------------------------------------------------
    // 1. Pre-start registration, post-start freeze, options overrides, & Workflow<I, O> handle
    // ---------------------------------------------------------------------------------------------

    @Test
    void preStartRegisterWorksAndPostStartRegisterThrowsIllegalState() {
        RunHandle<Receipt> run = preStartWorkflow.start("ord-1", new Order("ord-1", 4200));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);

        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-1", "pre-registered:4200")));
        assertThat(preStartWorkflow.status("ord-1")).contains(RunStatus.COMPLETED);

        assertThatThrownBy(() -> flows.register((LateOrdersWorkflow) (flow, order) ->
            new Receipt(order.id(), "late")))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("after Varde.start()");
    }

    @Test
    void workflowHandleSupportsStartSignalCancelStatusAndRejectsUnregistered() {
        Workflow<Order, Receipt> orders = flows.workflow(OrdersWorkflow.class);
        assertThat(orders.name()).isEqualTo("orders");

        // Explicit key + signal directly on the Workflow handle
        RunHandle<Receipt> run = orders.start("ord-2", new Order("ord-2", 9900));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(orders.status("ord-2")).contains(RunStatus.WAITING);

        orders.signal("ord-2", new Approval("alice"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(orders.status("ord-2")).contains(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-2", "approved:alice")));

        // Auto-generated key + cancel directly on the Workflow handle
        RunHandle<Receipt> cancelRun = orders.start(new Order("ord-3", 500));
        assertThat(tester.drive(cancelRun)).isEqualTo(RunStatus.WAITING);

        assertThat(orders.cancel(cancelRun.businessKey(), "customer cancelled")).isTrue();
        assertThat(tester.drive(cancelRun)).isEqualTo(RunStatus.CANCELLED);
        assertThat(orders.status(cancelRun.businessKey())).contains(RunStatus.CANCELLED);

        // Unregistered workflow spec fails cleanly on start
        Workflow<Order, Receipt> unregistered = flows.workflow(UnregisteredOrdersWorkflow.class);
        assertThatThrownBy(() -> unregistered.start("ord-0", new Order("ord-0", 100)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("unregistered-orders");
    }

    @Test
    void workflowOnConnectionCommitsAndRollsBack() throws Exception {
        Workflow<Order, Receipt> orders = flows.workflow(OrdersWorkflow.class);
        RunHandle<Receipt> committed;

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Workflow.ConnectionClient<Order, Receipt> client = orders.on(conn);
            client.start("tx-rolled-back", new Order("tx-rolled-back", 100));
            conn.rollback();

            committed = client.start("tx-committed", new Order("tx-committed", 200));
            conn.commit();
            client.afterCommit();
        }

        assertThat(orders.run("tx-rolled-back")).isEmpty();
        assertThat(orders.run("tx-committed")).isPresent();
        assertThat(tester.drive(committed)).isEqualTo(RunStatus.WAITING);

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Workflow.ConnectionClient<Order, Receipt> client = orders.on(conn);
            assertThat(client.signal(committed.id(), new Approval("bob"))).isEqualTo(SignalDelivery.DELIVERED);
            conn.commit();
            client.afterCommit();
        }

        assertThat(tester.drive(committed)).isEqualTo(RunStatus.COMPLETED);
        assertThat(committed.outcome()).contains(new RunOutcome.Completed<>(new Receipt("tx-committed", "approved:bob")));
    }

    @Test
    void voidWorkflowAndOverrideWorkflowOptionsWork() {
        Workflow<Order, Void> audit = flows.workflow(AuditOrdersWorkflow.class);
        RunHandle<Void> auditRun = audit.start("aud-1", new Order("aud-1", 100));
        assertThat(tester.drive(auditRun)).isEqualTo(RunStatus.COMPLETED);
        assertThat(auditSeen.get()).isEqualTo("aud-1");

        // overrideWorkflowOptions overrides version (1 -> 7) and retryPolicy (standard -> none) from configure()
        RunHandle<Receipt> ok = flows.start(OverriddenOrdersWorkflow.class, "ov-ok", new Order("ov-ok", 500));
        assertThat(tester.drive(ok)).isEqualTo(RunStatus.COMPLETED);
        assertThat(ok.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ov-ok", "v7")));
        assertThat(flows.admin().run(ok.id()).orElseThrow().workflowVersion()).isEqualTo(7);

        overriddenAttempts.set(0);
        RunHandle<Receipt> failing = flows.start(OverriddenOrdersWorkflow.class, "ov-fail", new Order("ov-fail", -1));
        assertThat(tester.runToEnd(failing)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(overriddenAttempts.get()).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // 2. Task -> Flow bridging
    // ---------------------------------------------------------------------------------------------

    @Test
    void topicHandlerStartsWorkflowAtomicallyWithLineageAndRollsBackOnFailure() throws Exception {
        Workflow<Order, Receipt> fulfillment = flows.workflow(OrderFulfillmentWorkflow.class);

        // 1. Failing topic handler must roll back the staged workflow start
        ext.varde().push(OrderIntakeTopic.class, "fail-me", new Order("fail-me", 100));
        ext.tester().drain(OrderIntakeTopic.class);
        assertThat(countFlowRuns("order-fulfillment", "fail-me")).isZero();

        // 2. Succeeding topic handler commits workflow start atomically with parent/root lineage
        ext.varde().push(OrderIntakeTopic.class, "ok-1", new Order("ok-1", 500));
        ext.tester().drain(OrderIntakeTopic.class);

        RunHandle<Receipt> run = fulfillment.run("ok-1").orElseThrow();
        // Verify driver task carries parent_id and root_id from the intake task while queued
        Lineage lineage = driverTaskLineage("flow.order-fulfillment", run.id().toString());
        assertThat(lineage.parentId()).isEqualTo(intakeTaskId.get());
        assertThat(lineage.rootId()).isEqualTo(intakeTaskId.get());

        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ok-1", "fulfilled:500")));
    }

    @Test
    void workflowFromTaskAndSameKeyAndBatchHandlerBridgeToFlow() {
        Workflow<Order, Receipt> processOrder = flows.workflow(ProcessOrderWorkflow.class);
        Workflow<Order, Receipt> explicitOrder = flows.workflow(ExplicitOrderWorkflow.class);

        ext.varde().push(OrderBatchTopic.class, "ord-99", new Order("ord-99", 777));
        ext.tester().drain(OrderBatchTopic.class);

        RunHandle<Receipt> r1 = processOrder.run("ord-99").orElseThrow();
        RunHandle<Receipt> r2 = explicitOrder.run("ord-99").orElseThrow();
        assertThat(tester.drive(r1)).isEqualTo(RunStatus.COMPLETED);
        assertThat(tester.drive(r2)).isEqualTo(RunStatus.COMPLETED);

        assertThat(r1.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-99", "via-batch")));
        assertThat(r2.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-99", "via-from")));
    }

    // ---------------------------------------------------------------------------------------------
    // 3. Flow -> Task bridging (including replay determinism and round-trip signal)
    // ---------------------------------------------------------------------------------------------

    @Test
    void flowPushToTopicAndKeyTopicIsExactlyOnceAcrossCrashReplay() {
        Workflow<Order, Receipt> checkout = flows.workflow(CheckoutWorkflow.class);

        // Crash after every step so the workflow replays multiple times
        Receipt receipt = tester.crashAfterEachStep(checkout, "ord-replay", new Order("ord-replay", 1200));
        ext.tester().drain(ShipmentsTopic.class);
        ext.tester().drain(AuditKeysTopic.class);
        ext.tester().drain(NotificationsTopic.class);

        assertThat(receipt).isEqualTo(new Receipt("ord-replay", "ENQUEUED:ENQUEUED:ENQUEUED"));
        assertThat(shipmentCount.get()).isEqualTo(1);
        assertThat(auditCount.get()).isEqualTo(1);
        assertThat(notificationCount.get()).isEqualTo(1);
    }

    @Test
    void flowPushesTopicAndTopicSignalsWorkflowBack() {
        Workflow<Order, Receipt> orderFlow = flows.workflow(OrderRoundTripWorkflow.class);

        RunHandle<Receipt> run = orderFlow.start("ord-rt", new Order("ord-rt", 3300));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        ext.tester().drain(ShipmentsRoundTripTopic.class);
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-rt", "TRK-ord-rt")));
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    private record Lineage(long parentId, long rootId) {}

    private int countFlowRuns(String workflowName, String businessKey) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT count(*) FROM varde.flow_run WHERE workflow_name = ? AND business_key = ?")) {
            ps.setString(1, workflowName);
            ps.setString(2, businessKey);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private Lineage driverTaskLineage(String driverTopic, String identifier) throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT q.parent_id, q.root_id FROM varde.run_queue q "
                     + "JOIN varde.topic t ON t.id = q.topic_id "
                     + "WHERE t.name = ? AND q.identifier = ?")) {
            ps.setString(1, driverTopic);
            ps.setString(2, identifier);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("driver task for %s/%s", driverTopic, identifier).isTrue();
                return new Lineage(rs.getLong(1), rs.getLong(2));
            }
        }
    }
}
