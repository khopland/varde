package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Workflows on running workers, awaited by polling. */
class WorkflowAwaitTest {

    static final WorkflowRef<String, String> GREET = WorkflowRef.of("greet", String.class, String.class);
    static final WorkflowRef<String, Void> FAIL = WorkflowRef.ofVoid("fail", String.class);
    static final WorkflowRef<String, Void> SLEEPY = WorkflowRef.ofVoid("sleepy", String.class);

    private final VardeFlows flows = VardeFlows.builder()
        .workflow(GREET, (flow, name) -> flow.step("greet", () -> "hello " + name))
        .workflow(FAIL, WorkflowOptions.builder().retryPolicy(RetryPolicy.none()).build(), (flow, name) -> {
            throw new IllegalStateException("no " + name);
        })
        .registration(WorkflowRegistration.of(SLEEPY, (flow, name) -> {
            flow.sleep(Duration.ofDays(1));
            return null;
        }))
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.configure(flows));

    @Test
    void awaitReturnsTheOutput() throws Exception {
        RunHandle<String> run = flows.start(GREET, "w-1", "world");
        assertThat(run.await(Duration.ofSeconds(20))).isEqualTo("hello world");
        assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void awaitThrowsForAFailedRun() {
        RunHandle<Void> run = flows.start(FAIL, "f-1", "luck");
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(20)))
            .isInstanceOf(FlowFailedException.class)
            .hasMessageContaining("no luck");
    }

    @Test
    void awaitTimesOutWhileTheRunWaits() throws Exception {
        RunHandle<Void> run = flows.start(SLEEPY, "s-1", "zz");
        assertThatThrownBy(() -> run.await(Duration.ofMillis(300)))
            .isInstanceOf(TimeoutException.class);
        ext.tester().advanceClock(Duration.ofDays(2));
        assertThat(run.awaitOutcome(Duration.ofSeconds(20))).isEqualTo(new RunOutcome.Completed<Void>(null));
    }
}
