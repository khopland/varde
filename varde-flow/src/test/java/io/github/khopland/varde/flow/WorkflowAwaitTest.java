package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Workflows on running workers, awaited by polling. */
class WorkflowAwaitTest {

    @VardeName("greet")
    @FunctionalInterface
    interface GreetWorkflow extends WorkflowHandler<String, String> {}

    @VardeName("fail")
    @FunctionalInterface
    interface FailWorkflow extends VoidWorkflowHandler<String> {}

    @VardeName("sleepy")
    @FunctionalInterface
    interface SleepyWorkflow extends VoidWorkflowHandler<String> {}

    @VardeName("gate")
    @FunctionalInterface
    interface GateWorkflow extends WorkflowHandler<String, String> {}

    record Open(String by) {}

    private final VardeFlows flows = VardeFlows.builder()
        .handler((GreetWorkflow) (flow, name) -> flow.step("greet", () -> "hello " + name))
        .handler((FailWorkflow) (flow, name) -> {
            throw new IllegalStateException("no " + name);
        })
        .overrideWorkflowOptions(FailWorkflow.class, o -> o.retryPolicy(RetryPolicy.none()))
        .handler((SleepyWorkflow) (flow, name) -> flow.sleep(Duration.ofDays(1)))
        .handler((GateWorkflow) (flow, name) -> name + " opened by " + flow.await(Open.class).by())
        .build();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
        .configure(flows));

    @Test
    void awaitReturnsTheOutput() throws Exception {
        RunHandle<String> run = flows.start(GreetWorkflow.class, "w-1", "world");
        assertThat(run.await(Duration.ofSeconds(20))).isEqualTo("hello world");
        assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void awaitThrowsForAFailedRun() {
        RunHandle<Void> run = flows.start(FailWorkflow.class, "f-1", "luck");
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(20)))
            .isInstanceOf(FlowFailedException.class)
            .hasMessageContaining("no luck");
    }

    @Test
    void awaitTimesOutWhileTheRunWaits() throws Exception {
        RunHandle<Void> run = flows.start(SleepyWorkflow.class, "s-1", "zz");
        assertThatThrownBy(() -> run.await(Duration.ofMillis(300)))
            .isInstanceOf(TimeoutException.class);
        ext.tester().advanceClock(Duration.ofDays(2));
        assertThat(run.awaitOutcome(Duration.ofSeconds(20))).isEqualTo(new RunOutcome.Completed<Void>(null));
    }

    @Test
    void awaitIsWokenByTheFinishNotificationAndListensOnlyOnceSomeoneAwaits() throws Exception {
        RunHandle<String> run = flows.start(GateWorkflow.class, "g-1", "gate");
        assertThat(flowListeners()).isZero();

        CompletableFuture<String> awaited = CompletableFuture.supplyAsync(() -> {
            try {
                return run.await(Duration.ofSeconds(20));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        // the first await opens the LISTEN connection
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (flowListeners() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(flowListeners()).isEqualTo(1);
        while (run.status() != RunStatus.WAITING && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        long sent = System.nanoTime();
        assertThat(run.signal(new Open("ann"))).isEqualTo(SignalDelivery.DELIVERED);
        assertThat(awaited.get(20, TimeUnit.SECONDS)).isEqualTo("gate opened by ann");
        // well under the 1 s fallback poll: the NOTIFY woke the waiter
        assertThat(Duration.ofNanos(System.nanoTime() - sent)).isLessThan(Duration.ofMillis(900));
    }

    @Test
    void cancelUnblocksAwaitingCallerWithCancelledOutcome() throws Exception {
        RunHandle<String> run = flows.start(GateWorkflow.class, "g-cancel", "gate");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (run.status() != RunStatus.WAITING && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(run.status()).isEqualTo(RunStatus.WAITING);

        CompletableFuture<RunOutcome<String>> awaited = CompletableFuture.supplyAsync(() -> {
            try {
                return run.awaitOutcome(Duration.ofSeconds(20));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });

        assertThat(run.cancel("no longer needed")).isTrue();
        assertThat(awaited.get(20, TimeUnit.SECONDS)).isEqualTo(new RunOutcome.Cancelled<>("no longer needed"));
        assertThat(run.status()).isEqualTo(RunStatus.CANCELLED);
    }

    private long flowListeners() throws Exception {
        try (Connection conn = ext.dataSource().getConnection();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                 "SELECT count(*) FROM pg_stat_activity WHERE query = 'LISTEN \"varde_flow_done\"'")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
