package io.github.khopland.varde.workflow;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Signals and finished children always wake a run up, whatever it was doing when they came. */
final class WakeUpTest {

    record Go(String value) {}

    interface TimeoutFlow extends WorkflowSpec<String, String> {}
    interface RaceFlow extends WorkflowSpec<String, String> {}
    interface CountFlow extends WorkflowSpec<Integer, Integer> {}
    interface WindowFlow extends WorkflowSpec<String, String> {}
    interface FailOnceFlow extends WorkflowSpec<String, String> {}

    /** Runs once, when the run with the key "b" looks at a signal. */
    private final AtomicReference<Runnable> whenBLooks = new AtomicReference<>();

    /** Runs once, when a message has been claimed but its run not yet loaded. */
    private final AtomicReference<Runnable> whenClaimed = new AtomicReference<>();
    private final AtomicInteger attempts = new AtomicInteger();

    private static final Workflow.Key<Integer> NUMBER = Workflow.Key.of("number", Integer.class);

    private final VardeWorkflows workflows = VardeWorkflows.of(
        Workflow.forSpec(TimeoutFlow.class)
            .await("go", Go.class, Duration.ofHours(2))
            .returns((run, ctx) -> ctx.probe(run, Go.class).map(Go::value).orElse("TIMED_OUT")),
        Workflow.forSpec(RaceFlow.class)
            .await("go", Go.class).where(Go.class, (run, go) -> {
                Runnable action = run.businessKey().equals("b") ? whenBLooks.getAndSet(null) : null;
                if (action != null) {
                    action.run();
                }
                return go != null && go.value().equals("yes");
            })
            .returns((run, ctx) -> ctx.require(run, Go.class).value()),
        Workflow.forSpec(CountFlow.class)
            .forEachParallel("all", (run, _) -> IntStream.range(0, run.input()).boxed().toList(), NUMBER,
                b -> b.await("go", Go.class))
            .returns((run, _) -> run.input()),
        Workflow.forSpec(WindowFlow.class)
            .configure(o -> o.keyUniqueness(KeyUniqueness.forDuration(Duration.ofHours(1))))
            .step("s", String.class, (run, _) -> run.input())
            .returns(String.class),
        Workflow.forSpec(FailOnceFlow.class)
            .doStep("first", (_, _) -> {})
            .step("fails", String.class, (run, _) -> {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("simulated");
                }
                return run.input();
            })
            .returns(String.class));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing()
        .configure(b -> b.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).configure(workflows)
            .observer(new VardeObserver() {
                @Override
                public void onEvent(TaskEvent event) {
                    Runnable action = event instanceof TaskEvent.Claimed ? whenClaimed.getAndSet(null) : null;
                    if (action != null) {
                        action.run();
                    }
                }
            }));

    @Test
    void aSignalIsDeliveredAtOnceWhenTheAwaitHasATimeout() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(TimeoutFlow.class, "k", "x");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        run.signal(new Go("yes"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>("yes"));
    }

    @Test
    void aSignalThatComesWhileTheRunParksIsNotLost() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> a = tester.start(RaceFlow.class, "a", "x");
        RunHandle<String> b = tester.start(RaceFlow.class, "b", "x");
        tester.driveAll();
        // Both runs look at a signal that they do not want, in one batch: a is done looking when b signals it
        whenBLooks.set(() -> a.signal(new Go("yes")));
        a.signal(new Go("no"));
        b.signal(new Go("no"));
        tester.driveAll();
        assertThat(whenBLooks.get()).isNull();
        assertThat(a.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(b.status()).isEqualTo(RunStatus.WAITING);
    }

    @Test
    void signalsThatWaitAreHandledTogether() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<Integer> run = tester.start(CountFlow.class, "k", 100);
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        long before = revision(run);
        for (int i = 0; i < 99; i++) {
            run.signal(new Go("v" + i));
        }
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(revision(run)).isEqualTo(before + 1);
        run.signal(new Go("last"));
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(run.outcome()).contains(new RunOutcome.Completed<>(100));
        assertThat(workflows.engine().store.nextActivation(run.id())).isEqualTo(Instant.MAX);
    }

    @Test
    void aRunGoesOnWhenItsNodeLostTheLeaseAndDoesNotKnowYet() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(FailOnceFlow.class, "k", "x");
        whenClaimed.set(() -> { // another node has given the message back to the queue, so that it waits for the run again
            try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
                assertThat(st.executeUpdate("UPDATE varde.run_queue SET stage = 0, node_id = NULL, lane_slot = NULL")).isOne();
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
        tester.driveAll();
        tester.advance(Duration.ofMinutes(1));
        tester.driveAll();
        assertThat(whenClaimed.get()).isNull();
        assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
    }

    private long revision(RunHandle<?> run) {
        return workflows.admin().run(run.id()).orElseThrow().revision();
    }

    @Test
    void aKeyStaysTakenForItsWindowAfterTheRunFinished() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(WindowFlow.class, "k", "x");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(tester.start(WindowFlow.class, "k", "y").id()).isEqualTo(run.id());
        tester.advance(Duration.ofHours(2));
        assertThat(tester.start(WindowFlow.class, "k", "z").created()).isTrue();
    }
}
