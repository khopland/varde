package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlowAdminTest {

    @VardeName("orders")
    @FunctionalInterface
    interface OrdersWorkflow extends WorkflowHandler<String, String> {}

    record Approval(String by) {}

    record Phase(String name) {}

    record Progress(int percent) {}

    private final AtomicReference<WorkflowHandler<String, String>> body = new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .defaultWorkflowOptions(o -> o.retryPolicy(RetryPolicy.none()))
        .handler((OrdersWorkflow) (flow, in) -> body.get().run(flow, in))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(flows));

    private FlowTester tester;
    private FlowAdmin admin;

    @BeforeEach
    void setUp() {
        tester = FlowTester.of(flows, ext.tester());
        admin = flows.admin();
    }

    @Test
    void listsFiltersCountsAndInspectsRunsJournalSignalsAndState() throws Exception {
        body.set((flow, in) -> {
            flow.publish(new Phase("awaiting"));
            String who = flow.await(Approval.class).by();
            String res = flow.step("finalize", () -> in + ":" + who);
            flow.publish(new Phase("done"));
            return res;
        });

        RunHandle<String> r1 = tester.start(OrdersWorkflow.class, "order-1", "a");
        RunHandle<String> r2 = tester.start(OrdersWorkflow.class, "order-2", "b");
        RunHandle<String> r3 = tester.start(OrdersWorkflow.class, "other-1", "c");

        tester.drive(r1);
        tester.drive(r2);
        tester.drive(r3);

        r1.signal(Approval.class, new Approval("alice"), "sig-1");
        tester.runToEnd(r1);

        assertThat(admin.registeredWorkflows()).containsExactly("orders");
        assertThat(admin.statusCounts("orders"))
            .containsEntry(RunStatus.COMPLETED, 1L)
            .containsEntry(RunStatus.WAITING, 2L);

        FlowAdmin.RunQuery waitingOrders = FlowAdmin.RunQuery.builder()
            .workflowName("orders")
            .status(RunStatus.WAITING)
            .businessKeyPrefix("order-")
            .build();
        assertThat(admin.countRuns(waitingOrders)).isEqualTo(1L);
        assertThat(admin.runs(waitingOrders)).extracting(FlowAdmin.RunInfo::businessKey)
            .containsExactly("order-2");

        FlowAdmin.RunInfo info = admin.run(r1.id()).orElseThrow();
        assertThat(info.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(info.generation()).isZero();
        assertThat(info.finishedAt()).isNotNull();

        List<FlowAdmin.JournalEntry> journal = admin.journal(r1.id());
        assertThat(journal).extracting(FlowAdmin.JournalEntry::kind)
            .containsExactly(EventKind.STATE, EventKind.WAIT_ANY, EventKind.SIGNAL, EventKind.STEP, EventKind.STATE);

        List<FlowAdmin.SignalInfo> signals = admin.signals(r1.id());
        assertThat(signals).hasSize(1);
        assertThat(signals.getFirst().signalName()).isEqualTo("approval");
        assertThat(signals.getFirst().dedupKey()).isEqualTo("sig-1");
        assertThat(signals.getFirst().consumedAt()).isNotNull();
        assertThat(signals.getFirst().consumedSeq()).isEqualTo(3);

        List<FlowAdmin.StateEntry> state = admin.state(r1.id());
        assertThat(state).extracting(FlowAdmin.StateEntry::stateKey).containsExactly("phase");
    }

    @Test
    void limitsWhatItReads() throws Exception {
        body.set((flow, in) -> {
            flow.publish(new Phase("one"));
            flow.step("a", () -> "a");
            flow.step("b", () -> "b");
            flow.await(Approval.class);
            return in;
        });
        RunHandle<String> run = tester.start(OrdersWorkflow.class, "limits", "x");
        tester.drive(run);
        run.signal(Approval.class, new Approval("alice"), "sig-1");
        run.signal(Approval.class, new Approval("bob"), "sig-2");

        assertThat(admin.journal(run.id(), 0)).hasSizeGreaterThan(2);
        assertThat(admin.journal(run.id(), 0, 2)).extracting(FlowAdmin.JournalEntry::seq)
            .isEqualTo(admin.journal(run.id(), 0).stream().limit(2).map(FlowAdmin.JournalEntry::seq).toList());
        assertThat(admin.signals(run.id(), 1)).extracting(FlowAdmin.SignalInfo::dedupKey).containsExactly("sig-1");
        assertThat(admin.state(run.id(), 1)).hasSize(1);
        assertThat(admin.children(run.id(), 1)).isEmpty();
        assertThatThrownBy(() -> admin.signals(run.id(), 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void queryTimeoutsEndReadsAndActionsThatWaitOnALock() throws Exception {
        body.set((flow, in) -> {
            flow.await(Approval.class);
            return in;
        });
        RunHandle<String> run = tester.start(OrdersWorkflow.class, "slow", "x");
        tester.drive(run);
        FlowAdmin impatient = admin.withQueryTimeout(Duration.ofSeconds(1));

        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            st.execute("LOCK TABLE " + ext.varde().schema() + ".flow_run IN ACCESS EXCLUSIVE MODE");
            assertThatThrownBy(() -> impatient.run(run.id())).isInstanceOf(VardeException.class);
            assertThatThrownBy(() -> impatient.terminate(run.id(), "stop")).isInstanceOf(VardeException.class);
            assertThatThrownBy(() -> impatient.cancel(run.id(), "stop")).isInstanceOf(VardeException.class);
            conn.rollback();
        }
        assertThat(impatient.run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);
        assertThat(impatient.cancel(run.id(), "stop")).isTrue();
        assertThat(tester.drive(run)).isEqualTo(RunStatus.CANCELLED);
        assertThatThrownBy(() -> admin.withQueryTimeout(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void terminateEndsWaitingRunAndPreventsFurtherActivations() {
        body.set((flow, in) -> {
            flow.await(Approval.class);
            return "done";
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "term-1", "x");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        assertThat(admin.terminate(run.id(), "operator stop")).isTrue();
        assertThat(admin.terminate(run.id(), "again")).isFalse();

        assertThat(run.status()).isEqualTo(RunStatus.TERMINATED);
        assertThat(run.outcome()).contains(new RunOutcome.Terminated<>("operator stop"));
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(1)))
            .isInstanceOf(FlowFailedException.class)
            .hasMessageContaining("operator stop");
    }

    @Test
    void reviveResumesStuckRunAfterFix() {
        AtomicBoolean broken = new AtomicBoolean(false);
        body.set((flow, in) -> {
            if (broken.get()) {
                flow.step("wrong-name", () -> "oops");
            } else {
                flow.step("first", () -> "ok");
            }
            flow.sleep(Duration.ofMinutes(5));
            return flow.step("second", () -> in + "-done");
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "stuck-1", "v");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);

        // Diverge code so replay gets stuck.
        broken.set(true);
        tester.advance(Duration.ofMinutes(6));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.STUCK);
        assertThat(admin.run(run.id()).orElseThrow().error()).isNotNull();

        // Deploy fix and revive via FlowAdmin.
        broken.set(false);
        assertThat(admin.revive(run.id())).isTrue();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("v-done"));
    }

    @Test
    void retryFromFailureReplaysCompletedStepsAndRetriesFailedStep() {
        AtomicInteger step1Calls = new AtomicInteger();
        AtomicBoolean failStep2 = new AtomicBoolean(true);

        body.set((flow, in) -> {
            String a = flow.step("step-1", () -> {
                step1Calls.incrementAndGet();
                return "A";
            });
            String b = flow.step("step-2", () -> {
                if (failStep2.get()) {
                    throw new IllegalStateException("downstream down");
                }
                return "B";
            });
            return a + b;
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "retry-1", "x");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(step1Calls.get()).isEqualTo(1);

        failStep2.set(false);
        assertThat(admin.retryFromFailure(run.id())).isTrue();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("AB"));
        assertThat(step1Calls.get()).isEqualTo(1);
    }

    @Test
    void rerunFromStartIncrementsGenerationClearsStateAndPreservesAuditJournal() {
        AtomicInteger step1Calls = new AtomicInteger();
        AtomicBoolean shouldFail = new AtomicBoolean(true);

        body.set((flow, in) -> {
            int n = flow.step("step-1", step1Calls::incrementAndGet);
            if (shouldFail.get()) {
                flow.publish(new Phase("failed-attempt"));
                throw new IllegalStateException("boom");
            }
            return "gen-" + n;
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "rerun-1", "x");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(run.query(Phase.class)).contains(new Phase("failed-attempt"));

        shouldFail.set(false);
        assertThat(admin.rerunFromStart(run.id())).isTrue();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("gen-2"));

        FlowAdmin.RunInfo info = admin.run(run.id()).orElseThrow();
        assertThat(info.generation()).isEqualTo(1);
        assertThat(run.query(Phase.class)).isEmpty();
        assertThat(admin.journal(run.id(), 0)).hasSize(2);
        assertThat(admin.journal(run.id(), 1)).hasSize(1);
    }

    @Test
    void resetToSeqTruncatesJournalAndUnconsumesLaterSignals() {
        AtomicInteger step1Calls = new AtomicInteger();
        AtomicBoolean failAfterSignal = new AtomicBoolean(true);

        body.set((flow, in) -> {
            String first = flow.step("step-1", () -> {
                step1Calls.incrementAndGet();
                return "S1";
            });
            String sig = flow.await(Approval.class).by();
            String last = flow.step("step-2", () -> {
                if (failAfterSignal.get()) {
                    throw new IllegalStateException("bad processing");
                }
                return first + "+" + sig;
            });
            return last;
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "reset-1", "x");
        tester.drive(run);
        run.signal(new Approval("yes"));
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(step1Calls.get()).isEqualTo(1);

        // Keep seq 1 (step-1), discard seq 2 (WAIT_ANY) and seq 3 (SIGNAL), un-consume signal.
        failAfterSignal.set(false);
        assertThat(admin.resetToSeq(run.id(), 1)).isTrue();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("S1+yes"));
        assertThat(step1Calls.get()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reopenedRunCompensatesAgainWhenItFailsAgain(boolean reset) {
        AtomicInteger undone = new AtomicInteger();
        body.set((flow, in) -> {
            flow.run("reserve", () -> {});
            flow.compensate("release", undone::incrementAndGet);
            flow.run("charge", () -> {
                throw new IllegalStateException("declined");
            });
            return "ok";
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "compensate-twice", "x");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(undone.get()).isEqualTo(1);

        assertThat(reset ? admin.resetToSeq(run.id(), 1) : admin.retryFromFailure(run.id())).isTrue();
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(undone.get()).isEqualTo(2);
    }

    @Test
    void resetToSeqLeavesSignalsOfEarlierGenerationsConsumed() {
        AtomicBoolean fail = new AtomicBoolean(true);
        body.set((flow, in) -> {
            String by = flow.await(Approval.class).by();
            if (fail.get()) {
                throw new IllegalStateException("boom");
            }
            return by;
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "reset-generations", "x");
        run.signal(new Approval("first"));
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(admin.rerunFromStart(run.id())).isTrue();
        run.signal(new Approval("second"));
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);

        fail.set(false);
        assertThat(admin.resetToSeq(run.id(), 0)).isTrue();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("second"));
    }

    @Test
    void resetToSeqUndoesWhatParallelBranchesRecordedAfterIt() {
        AtomicBoolean fail = new AtomicBoolean(true);
        AtomicInteger kept = new AtomicInteger();
        body.set((flow, in) -> {
            flow.all(List.of(b -> b.step("kept", kept::incrementAndGet)));
            List<String> approvals = flow.all(List.of(b -> b.await(Approval.class).by()));
            if (fail.get()) {
                throw new IllegalStateException("boom");
            }
            return approvals.getFirst();
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "reset-branches", "x");
        run.signal(new Approval("ann"));
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);

        fail.set(false);
        assertThat(admin.resetToSeq(run.id(), 1)).isTrue();
        assertThat(admin.journal(run.id())).extracting(FlowAdmin.JournalEntry::branchPath)
            .containsExactlyInAnyOrder("", "1/0");
        assertThat(admin.signals(run.id()).getFirst().consumedAt()).isNull();
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("ann"));
        assertThat(kept.get()).isEqualTo(1);
    }

    @Test
    void resetToSeqClearsStateThatOnlyRemovedEntriesPublished() {
        body.set((flow, in) -> {
            flow.publish(new Phase("started"));
            flow.publish(new Progress(50));
            flow.publish(new Phase("failing"));
            throw new IllegalStateException("boom");
        });

        RunHandle<String> run = tester.start(OrdersWorkflow.class, "reset-state", "x");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(run.query(Progress.class)).isPresent();

        assertThat(admin.resetToSeq(run.id(), 1)).isTrue();
        assertThat(run.query(Progress.class)).isEmpty();
        assertThat(run.query(Phase.class)).contains(new Phase("failing"));
    }
}
