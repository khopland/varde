package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class WorkflowStepOptionsAndStartOrSignalTest {

    private static final SignalRef<String> PING = SignalRef.of("ping", String.class);
    private static final WorkflowRef<String, String> WF = WorkflowRef.of("step-opts", String.class, String.class);

    private final AtomicReference<WorkflowHandler<String, String>> body =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(WF, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            (flow, in) -> body.get().run(flow, in))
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
    void perStepRetrySucceedsWithoutFailingWorkflow() {
        AtomicInteger attempts = new AtomicInteger();
        StepOptions opts = StepOptions.builder()
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).attempts(3))
            .build();

        body.set((flow, in) -> flow.step("flaky", opts, () -> {
            if (attempts.incrementAndGet() < 3) {
                throw new RuntimeException("transient");
            }
            return "ok:" + in;
        }));

        RunHandle<String> run = flows.start(WF, "retry-1", "A");
        RunOutcome<String> outcome = tester.runToEnd(run);

        assertThat(outcome).isEqualTo(new RunOutcome.Completed<>("ok:A"));
        assertThat(attempts.get()).isEqualTo(3);
    }

    @Test
    void catchableStepFailureReplaysDeterministicallyAcrossCrash() {
        AtomicInteger flakyRuns = new AtomicInteger();
        StepOptions opts = StepOptions.builder()
            .retryPolicy(RetryPolicy.none())
            .catchable(true)
            .build();

        body.set((flow, in) -> {
            String primary;
            try {
                primary = flow.step("primary-provider", opts, () -> {
                    flakyRuns.incrementAndGet();
                    throw new IllegalStateException("provider-1 down");
                });
            } catch (StepFailedException e) {
                primary = flow.step("fallback-provider", () -> "fallback:" + e.error().message());
            }
            return primary;
        });

        String result = tester.crashAfterEachStep(WF, "catch-1", "X");
        assertThat(result).isEqualTo("fallback:provider-1 down");
        // Even with crash-after-each-step, primary-provider ran ONCE and its failure replayed from the journal!
        assertThat(flakyRuns.get()).isEqualTo(1);
    }

    @Test
    void stepTimeoutInterruptsSlowStepAndCanBeCaught() {
        StepOptions opts = StepOptions.builder()
            .timeout(Duration.ofMillis(50))
            .catchable(true)
            .build();

        body.set((flow, in) -> {
            try {
                return flow.step("slow", opts, () -> {
                    Thread.sleep(Duration.ofSeconds(10));
                    return "never";
                });
            } catch (StepFailedException e) {
                return "timed-out:" + e.error().type();
            }
        });

        RunHandle<String> run = flows.start(WF, "timeout-1", "T");
        RunOutcome<String> outcome = tester.runToEnd(run);

        assertThat(outcome).isEqualTo(
            new RunOutcome.Completed<>("timed-out:java.util.concurrent.TimeoutException"));
    }

    @Test
    void startOrSignalCreatesRunAndDeliversSignalAtomicallyThenSignalsExistingRun() {
        body.set((flow, in) -> {
            String first = flow.await(PING);
            String second = flow.await(PING);
            return in + ":" + first + "+" + second;
        });

        RunHandle<String> h1 = flows.startOrSignal(WF, "entity-1", "init", PING, "msg1");
        assertThat(h1.created()).isTrue();

        tester.drive(h1);
        assertThat(flows.admin().run(h1.id()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);

        RunHandle<String> h2 = flows.startOrSignal(WF, "entity-1", "ignored", PING, "msg2");
        assertThat(h2.created()).isFalse();
        assertThat(h2.id()).isEqualTo(h1.id());

        RunOutcome<String> outcome = tester.runToEnd(h1);
        assertThat(outcome).isEqualTo(new RunOutcome.Completed<>("init:msg1+msg2"));
    }
}
