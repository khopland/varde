package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Year;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicFamily;
import io.github.khopland.varde.VardeBinding;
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

    record TaxFiling(String personId, long income) {}

    record TaxDecision(String personId, int year, long tax) {}

    record ShipmentRequest(String orderId, String destination) {}

    record ShipmentDone(String trackingId) {}

    static final SignalRef<String> APPROVAL = SignalRef.of("approval", String.class);
    static final SignalRef<ShipmentDone> SHIPPED = SignalRef.of("shipped", ShipmentDone.class);

    private final VardeFlows flows = VardeFlows.builder().build();

    private Workflow<Order, Receipt> preStartWorkflow;

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> {
            b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
                .configure(flows);
            // Mounted between configure(flows) and varde.start() — exercises deferred startup mounting
            preStartWorkflow = flows.workflow("pre-start-orders", Order.class, Receipt.class);
            preStartWorkflow.handle((flow, order) -> new Receipt(order.id(), "pre-mounted:" + order.cents()));
        });

    private FlowTester tester;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
    }

    // ---------------------------------------------------------------------------------------------
    // 1. Bound Workflow<I, O> handle & VardeBinding lifecycle
    // ---------------------------------------------------------------------------------------------

    @Test
    void preStartMountedWorkflowExecutesViaHandle() {
        RunHandle<Receipt> run = preStartWorkflow.start("ord-1", new Order("ord-1", 4200));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);

        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-1", "pre-mounted:4200")));
        assertThat(preStartWorkflow.status("ord-1")).contains(RunStatus.COMPLETED);
    }

    @Test
    void runtimeMountStartSignalCancelAndUnmountViaBinding() {
        Workflow<Order, Receipt> orders = flows.workflow("dynamic-orders", Order.class, Receipt.class);

        // Before handle(...) is called, starting fails because no handler is mounted
        assertThatThrownBy(() -> orders.start("ord-0", new Order("ord-0", 100)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dynamic-orders");

        try (VardeBinding binding = orders.handle((flow, order) -> {
            String approval = flow.await(APPROVAL);
            return new Receipt(order.id(), "approved:" + approval);
        })) {
            // Explicit key + signal directly on the Workflow handle
            RunHandle<Receipt> run = orders.start("ord-2", new Order("ord-2", 9900));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
            assertThat(orders.status("ord-2")).contains(RunStatus.WAITING);

            orders.signal("ord-2", APPROVAL, "alice");
            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(orders.status("ord-2")).contains(RunStatus.COMPLETED);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-2", "approved:alice")));

            // Auto-generated key + cancel directly on the Workflow handle
            RunHandle<Receipt> cancelRun = orders.start(new Order("ord-3", 500));
            assertThat(tester.drive(cancelRun)).isEqualTo(RunStatus.WAITING);

            assertThat(orders.cancel(cancelRun.businessKey(), "customer cancelled")).isTrue();
            assertThat(tester.drive(cancelRun)).isEqualTo(RunStatus.CANCELLED);
            assertThat(orders.status(cancelRun.businessKey())).contains(RunStatus.CANCELLED);
        }

        // After closing VardeBinding, the workflow is cleanly unmounted
        assertThatThrownBy(() -> orders.start("ord-4", new Order("ord-4", 100)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("dynamic-orders");

        // Re-mounting the same handle works cleanly
        try (VardeBinding remounted = orders.handle((flow, order) -> new Receipt(order.id(), "v2"))) {
            RunHandle<Receipt> run = orders.start("ord-5", new Order("ord-5", 100));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-5", "v2")));
        }
    }

    @Test
    void voidWorkflowAndWithOptionsWork() {
        AtomicReference<String> seen = new AtomicReference<>();
        Workflow<Order, Void> audit = flows.voidWorkflow("audit-orders", Order.class)
            .withOptions(WorkflowOptions.builder().retention(Duration.ofHours(1)).build());

        try (VardeBinding binding = audit.handle((flow, order) -> {
            seen.set(order.id());
            return null;
        })) {
            RunHandle<Void> run = audit.start("aud-1", new Order("aud-1", 100));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(seen.get()).isEqualTo("aud-1");
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 2. WorkflowFamily<K, I, O> & yearlyWorkflow
    // ---------------------------------------------------------------------------------------------

    @Test
    void yearlyWorkflowMountsStaticKeysAndSupportsRuntimeActivateDeactivate() {
        WorkflowFamily<Year, TaxFiling, TaxDecision> tax = flows
            .yearlyWorkflow("tax-assessment", TaxFiling.class, TaxDecision.class)
            .keys(Year.of(2025), Year.of(2026));

        List<Set<Year>> observedActive = new CopyOnWriteArrayList<>();
        tax.onActiveKeysChanged(observedActive::add);

        try (VardeBinding binding = tax.handle((year, flow, filing) -> {
            long rate = year.getValue() >= 2027 ? 25 : 22;
            return new TaxDecision(filing.personId(), year.getValue(), filing.income() * rate / 100);
        })) {
            assertThat(tax.activeKeys()).containsExactlyInAnyOrder(Year.of(2025), Year.of(2026));

            RunHandle<TaxDecision> r25 = tax.at(Year.of(2025)).start("p-1", new TaxFiling("p-1", 1000));
            RunHandle<TaxDecision> r26 = tax.at(Year.of(2026)).start("p-1", new TaxFiling("p-1", 2000));
            assertThat(tester.drive(r25)).isEqualTo(RunStatus.COMPLETED);
            assertThat(tester.drive(r26)).isEqualTo(RunStatus.COMPLETED);

            assertThat(r25.outcome()).contains(new RunOutcome.Completed<>(new TaxDecision("p-1", 2025, 220)));
            assertThat(r26.outcome()).contains(new RunOutcome.Completed<>(new TaxDecision("p-1", 2026, 440)));

            // Runtime activate 2027
            tax.activate(Year.of(2027));
            assertThat(tax.activeKeys()).containsExactlyInAnyOrder(Year.of(2025), Year.of(2026), Year.of(2027));

            RunHandle<TaxDecision> r27 = tax.at(Year.of(2027)).start("p-1", new TaxFiling("p-1", 1000));
            assertThat(tester.drive(r27)).isEqualTo(RunStatus.COMPLETED);
            assertThat(r27.outcome()).contains(new RunOutcome.Completed<>(new TaxDecision("p-1", 2027, 250)));

            // Runtime deactivate 2025
            tax.deactivate(Year.of(2025));
            assertThat(tax.activeKeys()).containsExactlyInAnyOrder(Year.of(2026), Year.of(2027));
            assertThatThrownBy(() -> tax.at(Year.of(2025)).start("p-2", new TaxFiling("p-2", 1000)))
                .isInstanceOf(IllegalArgumentException.class);

            assertThat(observedActive).isNotEmpty();
            assertThat(observedActive.getLast()).containsExactlyInAnyOrder(Year.of(2026), Year.of(2027));
        }

        // Closing family binding unmounts all active member workflows
        assertThatThrownBy(() -> tax.at(Year.of(2026)).start("p-3", new TaxFiling("p-3", 1000)))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> tax.at(Year.of(2027)).start("p-3", new TaxFiling("p-3", 1000)))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void workflowFamilySupportsCustomNamingAndKeyCodec() {
        record Tenant(String code) {}

        WorkflowFamily<Tenant, Order, Receipt> perTenant = flows
            .workflowFamily("tenant-orders", Tenant.class, Order.class, Receipt.class)
            .keyCodec(Tenant::code, Tenant::new)
            .naming(tenant -> "tenant-orders-" + tenant.code())
            .keys(new Tenant("acme"));

        assertThat(perTenant.at(new Tenant("acme")).name()).isEqualTo("tenant-orders-acme");

        try (VardeBinding binding = perTenant.handle((tenant, flow, order) ->
            new Receipt(order.id(), "tenant:" + tenant.code()))) {
            RunHandle<Receipt> run = perTenant.at(new Tenant("acme")).start("o-1", new Order("o-1", 100));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("o-1", "tenant:acme")));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 3. Task -> Flow bridging
    // ---------------------------------------------------------------------------------------------

    @Test
    void topicHandlerStartsWorkflowAtomicallyWithLineageAndRollsBackOnFailure() throws Exception {
        Topic<Order> intake = ext.varde().topic("order-intake", Order.class);
        Workflow<Order, Receipt> fulfillment = flows.workflow("order-fulfillment", Order.class, Receipt.class);

        AtomicInteger attempts = new AtomicInteger();
        AtomicLong intakeTaskId = new AtomicLong();

        try (VardeBinding wfBinding = fulfillment.handle((flow, order) ->
                 new Receipt(order.id(), "fulfilled:" + order.cents()));
             VardeBinding topicBinding = intake.handle(
                 io.github.khopland.varde.TopicOptions.builder().retryPolicy(RetryPolicy.none()).build(),
                 task -> {
                     Order order = task.payload();
                     intakeTaskId.set(task.id());
                     // Ambient TopicScope-aware start
                     fulfillment.start(order.id(), order);
                     if (attempts.incrementAndGet() == 1 && "fail-me".equals(order.id())) {
                         throw new RuntimeException("boom after staging workflow start");
                     }
                     return Decision.success();
                 })) {

            // 1. Failing topic handler must roll back the staged workflow start
            intake.push("fail-me", new Order("fail-me", 100));
            ext.tester().drain(intake.ref());
            assertThat(countFlowRuns("order-fulfillment", "fail-me")).isZero();

            // 2. Succeeding topic handler commits workflow start atomically with parent/root lineage
            intake.push("ok-1", new Order("ok-1", 500));
            ext.tester().drain(intake.ref());

            RunHandle<Receipt> run = fulfillment.run("ok-1").orElseThrow();
            // Verify driver task carries parent_id and root_id from the intake task while queued
            Lineage lineage = driverTaskLineage("flow.order-fulfillment", run.id().toString());
            assertThat(lineage.parentId()).isEqualTo(intakeTaskId.get());
            assertThat(lineage.rootId()).isEqualTo(intakeTaskId.get());

            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ok-1", "fulfilled:500")));
        }
    }

    @Test
    void workflowFromTaskAndSameKeyAndBatchHandlerBridgeToFlow() {
        Topic<Order> batchTopic = ext.varde().topic("order-batch", Order.class);
        Workflow<Order, Receipt> processOrder = flows.workflow("process-order", Order.class, Receipt.class);
        Workflow<Order, Receipt> explicitOrder = flows.workflow("explicit-order", Order.class, Receipt.class);

        io.github.khopland.varde.BatchHandler<Order> batchHandler = tasks -> {
            java.util.Map<Long, Decision> out = new java.util.LinkedHashMap<>();
            for (var task : tasks) {
                io.github.khopland.varde.TopicScope.run(task, () -> {
                    Order order = task.payload();
                    // sameKey uses task.identifier()
                    processOrder.sameKey(order);
                    // explicit from(task) escape hatch
                    explicitOrder.from(task).start(order.id(), order);
                    out.put(task.id(), Decision.success());
                });
            }
            return out;
        };

        try (VardeBinding wf1 = processOrder.handle((flow, order) -> new Receipt(order.id(), "via-batch"));
             VardeBinding wf2 = explicitOrder.handle((flow, order) -> new Receipt(order.id(), "via-from"));
             VardeBinding pipeBinding = batchTopic.handleBatch(batchHandler)) {

            batchTopic.push("ord-99", new Order("ord-99", 777));
            ext.tester().drain(batchTopic.ref());

            RunHandle<Receipt> r1 = processOrder.run("ord-99").orElseThrow();
            RunHandle<Receipt> r2 = explicitOrder.run("ord-99").orElseThrow();
            assertThat(tester.drive(r1)).isEqualTo(RunStatus.COMPLETED);
            assertThat(tester.drive(r2)).isEqualTo(RunStatus.COMPLETED);

            assertThat(r1.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-99", "via-batch")));
            assertThat(r2.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-99", "via-from")));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 4. Flow -> Task bridging (including replay determinism and round-trip signal)
    // ---------------------------------------------------------------------------------------------

    @Test
    void flowPushToTopicKeyTopicAndTopicFamilyIsExactlyOnceAcrossCrashReplay() {
        Topic<ShipmentRequest> shipments = ext.varde().topic("shipments", ShipmentRequest.class);
        Topic<Void> auditKeys = ext.varde().keyTopic("audit-keys");
        TopicFamily<Year, Order> archive = ext.varde().yearlyTopic("order-archive", Order.class)
            .keys(Year.of(2026));
        Workflow<Order, Receipt> checkout = flows.workflow("checkout", Order.class, Receipt.class);

        AtomicInteger shipmentCount = new AtomicInteger();
        AtomicInteger auditCount = new AtomicInteger();
        AtomicInteger archiveCount = new AtomicInteger();

        try (VardeBinding shipBinding = shipments.handle(task -> {
                 shipmentCount.incrementAndGet();
                 return Decision.success();
             });
             VardeBinding auditBinding = auditKeys.handleKey(key -> {
                 auditCount.incrementAndGet();
                 return Decision.success();
             });
             VardeBinding archiveBinding = archive.handle((year, task) -> {
                 archiveCount.incrementAndGet();
                 return Decision.success();
             });
             VardeBinding wfBinding = checkout.handle((flow, order) -> {
                 PushResult r1 = flow.push(shipments, order.id(), new ShipmentRequest(order.id(), "Oslo"));
                 PushResult r2 = flow.push(auditKeys, order.id());
                 PushResult r3 = flow.push(archive.at(Year.of(2026)), order.id(), order);
                 return new Receipt(order.id(), r1.status() + ":" + r2.status() + ":" + r3.status());
             })) {

            // Crash after every step so the workflow replays multiple times
            Receipt receipt = tester.crashAfterEachStep(checkout, "ord-replay", new Order("ord-replay", 1200));
            ext.tester().drain(shipments.ref());
            ext.tester().drain(auditKeys.ref());
            ext.tester().drain(archive.at(Year.of(2026)).ref());

            assertThat(receipt).isEqualTo(new Receipt("ord-replay", "ENQUEUED:ENQUEUED:ENQUEUED"));
            assertThat(shipmentCount.get()).isEqualTo(1);
            assertThat(auditCount.get()).isEqualTo(1);
            assertThat(archiveCount.get()).isEqualTo(1);
        }
    }

    @Test
    void flowPushesTopicAndTopicSignalsWorkflowBack() {
        Topic<ShipmentRequest> shipments = ext.varde().topic("shipments-rt", ShipmentRequest.class);
        Workflow<Order, Receipt> orderFlow = flows.workflow("order-roundtrip", Order.class, Receipt.class);

        try (VardeBinding shipBinding = shipments.handle(task -> {
                 ShipmentRequest req = task.payload();
                 // Inside a Topic handler, signal the waiting workflow atomically on task commit!
                 orderFlow.signal(req.orderId(), SHIPPED, new ShipmentDone("TRK-" + req.orderId()));
                 return Decision.success();
             });
             VardeBinding wfBinding = orderFlow.handle((flow, order) -> {
                 flow.push(shipments, order.id(), new ShipmentRequest(order.id(), "Bergen"));
                 ShipmentDone done = flow.await(SHIPPED);
                 return new Receipt(order.id(), done.trackingId());
             })) {

            RunHandle<Receipt> run = orderFlow.start("ord-rt", new Order("ord-rt", 3300));
            assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

            ext.tester().drain(shipments.ref());
            assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.outcome()).contains(new RunOutcome.Completed<>(new Receipt("ord-rt", "TRK-ord-rt")));
        }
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
