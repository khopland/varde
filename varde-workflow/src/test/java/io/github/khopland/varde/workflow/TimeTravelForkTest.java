package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTestClock;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkPreview;
import io.github.khopland.varde.workflow.WorkflowAdmin.ForkResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchOptions;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchResult;
import io.github.khopland.varde.workflow.WorkflowAdmin.PatchedValue;
import io.github.khopland.varde.workflow.WorkflowAdmin.RevisionConflictException;
import io.github.khopland.varde.workflow.WorkflowAdmin.RewindCompensationPolicy;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class TimeTravelForkTest {

    record Order(String id, int amount) {}
    record Customer(String name, boolean approved) {}
    record Receipt(String customer, int amount) {}

    static final class OrderFlow implements FlowHandler<Order, Receipt> {
        private final AtomicInteger loadCalls;
        private final AtomicInteger chargeCalls;

        OrderFlow(AtomicInteger loadCalls, AtomicInteger chargeCalls) {
            this.loadCalls = loadCalls;
            this.chargeCalls = chargeCalls;
        }

        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.standard().attempts(1));
        }

        @Override
        public Receipt run(Order order, Flow flow) {
            Customer customer = flow.step("load", () -> {
                loadCalls.incrementAndGet();
                return new Customer("alice", false);
            });
            String charge = flow.step("charge", () -> {
                chargeCalls.incrementAndGet();
                if (!customer.approved()) {
                    throw new IllegalStateException("customer not approved: " + customer.name());
                }
                return "charged-" + customer.name();
            });
            return new Receipt(charge, order.amount());
        }
    }

    static final class SagaFlow implements FlowHandler<String, String> {
        private final AtomicInteger reserveCalls;
        private final AtomicInteger undoCalls;
        private final AtomicBoolean failSecond;

        SagaFlow(AtomicInteger reserveCalls, AtomicInteger undoCalls, AtomicBoolean failSecond) {
            this.reserveCalls = reserveCalls;
            this.undoCalls = undoCalls;
            this.failSecond = failSecond;
        }

        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.standard().attempts(1));
        }

        @Override
        public String run(String input, Flow flow) {
            String res = flow.step("reserve", () -> "res-" + reserveCalls.incrementAndGet());
            flow.compensate("release", () -> undoCalls.incrementAndGet());
            flow.step("capture", () -> {
                if (failSecond.get()) {
                    throw new IllegalStateException("capture failed");
                }
                return "ok:" + res;
            });
            return res;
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
    void forkFromStepAndPatchAndResumeWithCodecValidationAndAudit() {
        AtomicInteger loadCalls = new AtomicInteger();
        AtomicInteger chargeCalls = new AtomicInteger();

        VardeWorkflows workflows = VardeWorkflows.of(new OrderFlow(loadCalls, chargeCalls));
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
            WorkflowTester wt = WorkflowTester.of(workflows, tester);

            // 1) Initial run fails at 'charge' because customer.approved == false
            RunHandle<Receipt> original = wt.start(OrderFlow.class, "ord-1", new Order("1", 100));
            assertThat(wt.runToEnd(original)).isInstanceOf(RunOutcome.Failed.class);
            assertThat(loadCalls.get()).isEqualTo(1);
            assertThat(chargeCalls.get()).isEqualTo(1);

            WorkflowAdmin admin = workflows.admin().by("kari");
            long origRev = admin.run(original.id()).orElseThrow().revision();

            // 2) Codec validation rejects bad JSON before writing anything
            assertThatThrownBy(() -> admin.previewFork(original.id(), ForkOptions.builder()
                .overrideStep("load", PatchedValue.json("{not valid json"))
                .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("codec validation");

            // 3) Preview fork with patched 'load' output
            ForkOptions forkOpts = ForkOptions.builder()
                .newBusinessKey("ord-1-fork")
                .overrideStep("load", PatchedValue.json("{\"name\":\"alice\",\"approved\":true}"))
                .expectedRevision(origRev)
                .reason("manual credit override")
                .build();
            ForkPreview preview = admin.previewFork(original.id(), forkOpts);
            assertThat(preview.valid()).isTrue();
            assertThat(preview.keptSteps()).containsExactly("load");
            assertThat(preview.patchedSteps()).containsExactly("load");
            assertThat(preview.droppedSteps()).containsExactly("charge");

            // 4) Execute fork -> completes without re-running 'load', original stays FAILED
            ForkResult forked = admin.forkFromStep(original.id(), forkOpts);
            assertThat(forked.businessKey()).isEqualTo("ord-1-fork");

            RunHandle<Receipt> forkedHandle = workflows.run(OrderFlow.class, forked.runId()).orElseThrow();
            RunOutcome<Receipt> forkedOutcome = wt.runToEnd(forkedHandle);
            assertThat(forkedOutcome).isEqualTo(new RunOutcome.Completed<>(new Receipt("charged-alice", 100)));
            assertThat(loadCalls.get()).isEqualTo(1); // 'load' was NOT re-executed!
            assertThat(chargeCalls.get()).isEqualTo(2);
            assertThat(admin.run(original.id()).orElseThrow().status()).isEqualTo(RunStatus.FAILED);

            // 5) Stale expectedRevision is rejected with RevisionConflictException
            assertThatThrownBy(() -> admin.patchAndResume(original.id(), PatchOptions.builder()
                .overrideStep("load", PatchedValue.json("{\"name\":\"alice\",\"approved\":true}"))
                .expectedRevision(origRev + 99)
                .build()))
                .isInstanceOf(RevisionConflictException.class);

            // 6) In-place patchAndResume on the original run preserves runId and businessKey
            PatchResult patched = admin.patchAndResume(original.id(), PatchOptions.builder()
                .overrideStep("load", PatchedValue.json("{\"name\":\"alice-patched\",\"approved\":true}"))
                .expectedRevision(origRev)
                .reason("in-place recovery")
                .build());
            assertThat(patched.runId()).isEqualTo(original.id());
            assertThat(patched.newRevision()).isEqualTo(origRev + 1);

            RunOutcome<Receipt> resumedOutcome = wt.runToEnd(original);
            assertThat(resumedOutcome).isEqualTo(new RunOutcome.Completed<>(new Receipt("charged-alice-patched", 100)));
            assertThat(loadCalls.get()).isEqualTo(1); // still NOT re-executed!
            assertThat(chargeCalls.get()).isEqualTo(3);

            // 7) Audit log recorded both FORK_WORKFLOW and PATCH_WORKFLOW
            List<AdminAction> actions = varde.admin().history().latest(null, 10);
            assertThat(actions).extracting(AdminAction::kind)
                .contains(AdminAction.Kind.FORK_WORKFLOW, AdminAction.Kind.PATCH_WORKFLOW);
            assertThat(actions).extracting(AdminAction::who).contains("kari");
        }
    }

    @Test
    void compensationGuardRejectsByDefaultAndAllowsReexecuteUndone() {
        AtomicInteger reserveCalls = new AtomicInteger();
        AtomicInteger undoCalls = new AtomicInteger();
        AtomicBoolean failSecond = new AtomicBoolean(true);

        VardeWorkflows workflows = VardeWorkflows.of(new SagaFlow(reserveCalls, undoCalls, failSecond));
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
            WorkflowTester wt = WorkflowTester.of(workflows, tester);

            RunHandle<String> run = wt.start(SagaFlow.class, "saga-1", "x");
            assertThat(wt.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
            assertThat(reserveCalls.get()).isEqualTo(1);
            assertThat(undoCalls.get()).isEqualTo(1);

            WorkflowAdmin admin = workflows.admin();
            // Default REJECT policy blocks rewinding past already-compensated 'reserve'
            ForkOptions rejectOpts = ForkOptions.builder().rewindToStep("capture").build();
            ForkPreview blockedPreview = admin.previewFork(run.id(), rejectOpts);
            assertThat(blockedPreview.valid()).isFalse();
            assertThat(blockedPreview.warnings()).anyMatch(w -> w.contains("already-compensated"));
            assertThatThrownBy(() -> admin.forkFromStep(run.id(), rejectOpts))
                .isInstanceOf(IllegalArgumentException.class);

            // REEXECUTE_UNDONE allows it and re-runs 'reserve' before 'capture'
            failSecond.set(false);
            ForkResult forked = admin.forkFromStep(run.id(), ForkOptions.builder()
                .newBusinessKey("saga-1-fork")
                .rewindToStep("capture")
                .compensationPolicy(RewindCompensationPolicy.REEXECUTE_UNDONE)
                .build());
            RunHandle<String> forkedHandle = workflows.run(SagaFlow.class, forked.runId()).orElseThrow();
            RunOutcome<String> outcome = wt.runToEnd(forkedHandle);
            assertThat(outcome).isEqualTo(new RunOutcome.Completed<>("res-2"));
            assertThat(reserveCalls.get()).isEqualTo(2);
        }
    }
}
