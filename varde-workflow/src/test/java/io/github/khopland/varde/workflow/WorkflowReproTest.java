package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class WorkflowReproTest {

    record OrderInput(String orderId, String email, int amount) {}
    record Customer(String id, boolean vip) {}
    record Receipt(String chargeId, Instant chargedAt) {}

    static final class OrderFlow implements WorkflowHandler<OrderInput, Receipt> {
        private final AtomicInteger loadCalls;
        private final AtomicInteger chargeCalls;
        private final AtomicInteger shipCalls;
        private final AtomicBoolean failCharge;
        private final AtomicReference<Instant> observedNow;

        OrderFlow(
            AtomicInteger loadCalls,
            AtomicInteger chargeCalls,
            AtomicInteger shipCalls,
            AtomicBoolean failCharge,
            AtomicReference<Instant> observedNow
        ) {
            this.loadCalls = loadCalls;
            this.chargeCalls = chargeCalls;
            this.shipCalls = shipCalls;
            this.failCharge = failCharge;
            this.observedNow = observedNow;
        }

        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.standard().attempts(1));
        }

        @Override
        public Receipt run(OrderInput input, Flow flow) {
            Customer customer = flow.step("load", () -> {
                loadCalls.incrementAndGet();
                return new Customer("cust-" + input.orderId(), false);
            });
            Receipt receipt = flow.step("charge", () -> {
                chargeCalls.incrementAndGet();
                observedNow.set(flow.now());
                if (failCharge.get() && !customer.vip()) {
                    throw new IllegalStateException("card declined for " + customer.id());
                }
                return new Receipt("chg-" + customer.id(), flow.now());
            });
            flow.step("ship", () -> {
                shipCalls.incrementAndGet();
                return "shipped:" + receipt.chargeId();
            });
            return receipt;
        }
    }

    private static final PayloadCodecs CODECS = new JacksonPayloadCodecs(JsonMapper.builder().build());
    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    private final VardeTestClock clock = new VardeTestClock();

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    @Test
    void exportAndReplayWorkflowFailureWithoutCallingPriorSteps() {
        AtomicInteger prodLoads = new AtomicInteger();
        AtomicInteger prodCharges = new AtomicInteger();
        AtomicInteger prodShips = new AtomicInteger();
        AtomicReference<Instant> prodNow = new AtomicReference<>();

        VardeWorkflows workflows = VardeWorkflows.of(
            new OrderFlow(prodLoads, prodCharges, prodShips, new AtomicBoolean(true), prodNow)
        );
        ReproBundle bundle;
        try (Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .codecs(CODECS)
                .clockOffsetSupplier(clock)
                .configure(workflows)
                .build();
             VardeTester tester = VardeTester.of(List.of(varde), clock::advance)) {
            clock.attach(varde);
            varde.start();
            tester.setManualProcessing(true);
            tester.setClock(Instant.parse("2026-07-01T08:00:00Z"));
            WorkflowTester wt = WorkflowTester.of(workflows, tester);

            RunHandle<Receipt> handle = wt.start(OrderFlow.class, "order-99",
                new OrderInput("99", "bob@example.com", 250));
            RunOutcome<Receipt> prodOutcome = wt.runToEnd(handle);
            assertThat(prodOutcome).isInstanceOf(RunOutcome.Failed.class);
            assertThat(prodLoads.get()).isEqualTo(1);
            assertThat(prodCharges.get()).isEqualTo(1);
            assertThat(prodShips.get()).isEqualTo(0);

            // Export redacted repro bundle from Postgres and round-trip through JSON
            bundle = ReproBundle.fromJson(
                workflows.admin().exportRepro(handle.id()).orElseThrow().toJson()
            );
        }

        assertThat(bundle.kind()).isEqualTo(ReproBundle.Kind.WORKFLOW);
        assertThat(bundle.redaction().redactedPaths()).contains("$.workflow.input.email");
        assertThat(bundle.workflow().journal()).isNotEmpty();

        // Replay locally: fix the bug (failCharge=false), verify 'load' is NOT called (served from journal)
        AtomicInteger replayLoads = new AtomicInteger();
        AtomicInteger replayCharges = new AtomicInteger();
        AtomicInteger replayShips = new AtomicInteger();
        AtomicReference<Instant> replayNow = new AtomicReference<>();

        var result = WorkflowRepro.of(
                new OrderFlow(replayLoads, replayCharges, replayShips, new AtomicBoolean(false), replayNow), CODECS)
            .fromFailure()
            .replay(bundle);

        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(result.outcome()).isInstanceOf(RunOutcome.Completed.class);
        assertThat(replayLoads.get()).isZero();
        assertThat(replayCharges.get()).isEqualTo(1);
        assertThat(replayShips.get()).isEqualTo(1);
        assertThat(result.executedSteps()).containsExactly("charge", "ship");
        assertThat(replayNow.get()).isEqualTo(prodNow.get());

        // Override 'load' step output (vip=true) + stopAfter('charge') so 'ship' never executes
        AtomicInteger loads2 = new AtomicInteger();
        AtomicInteger charges2 = new AtomicInteger();
        AtomicInteger ships2 = new AtomicInteger();
        var stopped = WorkflowRepro.of(
                new OrderFlow(loads2, charges2, ships2, new AtomicBoolean(true), new AtomicReference<>()), CODECS)
            .fromFailure()
            .overrideStep("load", new Customer("cust-vip", true))
            .stopAfter("charge")
            .replay(bundle);

        assertThat(stopped.stoppedEarly()).isTrue();
        assertThat(stopped.stoppedAfterStep()).isEqualTo("charge");
        assertThat(loads2.get()).isZero();
        assertThat(charges2.get()).isEqualTo(1);
        assertThat(ships2.get()).isZero();
    }
}
