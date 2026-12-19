package io.github.khopland.varde.flow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

class WorkflowSagaTest {

    record Approved(String by) {}

    @VardeName("saga")
    @FunctionalInterface
    interface SagaWorkflow extends WorkflowHandler<String, String> {}

    @VardeName("saga-retry")
    @FunctionalInterface
    interface SagaRetryWorkflow extends WorkflowHandler<String, String> {}

    private final AtomicReference<WorkflowHandler<String, String>> body =
        new AtomicReference<>((flow, in) -> in);
    private final AtomicReference<WorkflowHandler<String, String>> retryBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .handler((SagaWorkflow) (flow, in) -> body.get().run(flow, in))
        .overrideWorkflowOptions(SagaWorkflow.class, o -> o.retryPolicy(RetryPolicy.none()))
        .handler((SagaRetryWorkflow) (flow, in) -> retryBody.get().run(flow, in))
        .overrideWorkflowOptions(SagaRetryWorkflow.class, o -> o
            .retryPolicy(RetryPolicy.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).attempts(3)))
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
    void runsCompensationsInLifoOrderOnFailureAndPreservesForwardError() {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        body.set((flow, orderId) -> {
            String flight = flow.step("book-flight", () -> {
                log.add("book-flight:" + orderId);
                return "FL-" + orderId;
            });
            flow.compensate("cancel-flight", () -> log.add("cancel-flight:" + flight));

            String hotel = flow.step("book-hotel", () -> {
                log.add("book-hotel:" + orderId);
                return "HT-" + orderId;
            });
            flow.compensate("cancel-hotel", () -> log.add("cancel-hotel:" + hotel));

            flow.run("charge-card", () -> {
                log.add("charge-card:" + orderId);
                throw new IllegalStateException("card declined");
            });
            return "booked";
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "order-1", "ORD-1");
        RunOutcome<String> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        RunOutcome.Failed<String> failed = (RunOutcome.Failed<String>) outcome;
        assertThat(failed.error().type()).isEqualTo(IllegalStateException.class.getName());
        assertThat(failed.error().message()).isEqualTo("card declined");

        assertThat(log).containsExactly(
            "book-flight:ORD-1",
            "book-hotel:ORD-1",
            "charge-card:ORD-1",
            "cancel-hotel:HT-ORD-1",
            "cancel-flight:FL-ORD-1"
        );

        List<FlowAdmin.JournalEntry> journal = flows.admin().journal(run.id());
        assertThat(journal)
            .filteredOn(e -> e.kind() == EventKind.COMPENSATION)
            .extracting(FlowAdmin.JournalEntry::branchPath, FlowAdmin.JournalEntry::seq, FlowAdmin.JournalEntry::name)
            .containsExactly(
                Tuple.tuple("comp", 1, "cancel-hotel"),
                Tuple.tuple("comp", 2, "cancel-flight")
            );
    }

    @Test
    void runsCompensationsInLifoOrderWhenCancelledWhileWaiting() {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        body.set((flow, orderId) -> {
            String reservation = flow.step("reserve-stock", () -> {
                log.add("reserve:" + orderId);
                return "RES-" + orderId;
            });
            flow.compensate("release-stock", () -> log.add("release:" + reservation));

            flow.await(Approved.class);
            return "shipped";
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "cancel-1", "ORD-2");
        tester.drive(run);
        assertThat(flows.admin().run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.WAITING);

        flows.cancel(run.id(), "customer changed mind");
        RunOutcome<String> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOf(RunOutcome.Cancelled.class);
        assertThat(log).containsExactly("reserve:ORD-2", "release:RES-ORD-2");
    }

    @Test
    void retriesFailedCompensationWithoutRerunningCompletedCompensations() {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger comp1Attempts = new AtomicInteger();
        AtomicInteger comp2Attempts = new AtomicInteger();

        retryBody.set((flow, id) -> {
            flow.run("step-1", () -> log.add("step-1"));
            flow.compensate("comp-1", () -> {
                int n = comp1Attempts.incrementAndGet();
                log.add("comp-1#" + n);
                if (n == 1) {
                    throw new RuntimeException("transient comp-1 error");
                }
            });

            flow.run("step-2", () -> log.add("step-2"));
            flow.compensate("comp-2", () -> {
                int n = comp2Attempts.incrementAndGet();
                log.add("comp-2#" + n);
            });

            flow.run("step-3", () -> {
                throw new IllegalStateException("step-3 boom");
            });
            return "done";
        });

        RunHandle<String> run = flows.start(SagaRetryWorkflow.class, "retry-1", "X");
        RunOutcome<String> outcome = tester.runToEnd(run);

        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        assertThat(comp2Attempts.get()).isEqualTo(1);
        assertThat(comp1Attempts.get()).isEqualTo(2);
        assertThat(log).containsExactly("step-1", "step-2", "comp-2#1", "comp-1#1", "comp-1#2");
    }

    @Test
    void compensationFailedCanBeRevivedByAdmin() {
        AtomicBoolean compBroken = new AtomicBoolean(true);
        List<String> log = Collections.synchronizedList(new ArrayList<>());

        body.set((flow, id) -> {
            flow.run("step-a", () -> log.add("step-a"));
            flow.compensate("undo-a", () -> {
                if (compBroken.get()) {
                    throw new RuntimeException("downstream down");
                }
                log.add("undo-a");
            });

            flow.run("step-b", () -> {
                throw new IllegalArgumentException("bad input");
            });
            return "ok";
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "revive-1", "Y");
        tester.drive(run);

        assertThat(flows.admin().run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.COMPENSATION_FAILED);
        assertThat(log).containsExactly("step-a");

        compBroken.set(false);
        assertThat(flows.admin().revive(run.id())).isTrue();

        RunOutcome<String> outcome = tester.runToEnd(run);
        assertThat(outcome).isInstanceOf(RunOutcome.Failed.class);
        assertThat(((RunOutcome.Failed<String>) outcome).error().message()).isEqualTo("bad input");
        assertThat(log).containsExactly("step-a", "undo-a");
    }

    @Test
    void compensatesParallelBranchesInBranchOrderHoweverTheyFinished() {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch secondRegistered = new CountDownLatch(1);
        AtomicBoolean undoFails = new AtomicBoolean(true);
        retryBody.set((flow, id) -> {
            flow.all(List.of(
                b -> {
                    b.run("book-0", secondRegistered::await);
                    b.compensate("undo-0", () -> {
                        log.add("undo-0");
                        if (undoFails.getAndSet(false)) {
                            throw new IllegalStateException("transient");
                        }
                    });
                    return "";
                },
                b -> {
                    b.run("book-1", () -> {});
                    b.compensate("undo-1", () -> log.add("undo-1"));
                    secondRegistered.countDown();
                    return "";
                }));
            flow.run("charge", () -> {
                throw new IllegalStateException("declined");
            });
            return "ok";
        });

        RunHandle<String> run = flows.start(SagaRetryWorkflow.class, "parallel-saga", "x");
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        // undo-1 ran first, so the retry after undo-0 failed must find it done
        assertThat(log).containsExactly("undo-1", "undo-0", "undo-0");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void compensatesWhatALosingBranchOfARaceDid(boolean cancelled) {
        List<String> log = Collections.synchronizedList(new ArrayList<>());
        body.set((flow, id) -> {
            CountDownLatch loserRegistered = new CountDownLatch(1);
            flow.race(List.of(
                b -> {
                    b.run("reserve-slow", () -> log.add("reserve-slow"));
                    b.compensate("release-slow", () -> log.add("release-slow"));
                    loserRegistered.countDown();
                    b.await(Approved.class);
                    return "slow";
                },
                b -> {
                    b.run("reserve-fast", () -> {
                        loserRegistered.await();
                        log.add("reserve-fast");
                    });
                    b.compensate("release-fast", () -> log.add("release-fast"));
                    return "fast";
                }));
            if (cancelled) {
                flow.sleep(Duration.ofHours(1));
            }
            throw new IllegalStateException("too late");
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "race-saga", "x");
        tester.drive(run);
        if (cancelled) {
            assertThat(run.status()).isEqualTo(RunStatus.WAITING);
            run.cancel("stop");
        }
        assertThat(tester.runToEnd(run)).isInstanceOf(cancelled ? RunOutcome.Cancelled.class : RunOutcome.Failed.class);
        assertThat(log).containsExactly("reserve-slow", "reserve-fast", "release-fast", "release-slow");
    }

    @Test
    void runToEndReportsARunThatGaveUpCompensating() {
        body.set((flow, id) -> {
            flow.run("reserve", () -> {});
            flow.compensate("release", () -> {
                throw new IllegalStateException("downstream down");
            });
            throw new IllegalStateException("boom");
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "run-to-end-comp-failed", "x");
        assertThatThrownBy(() -> tester.runToEnd(run))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("failed to compensate")
            .hasMessageNotContaining("no activation scheduled");
        assertThat(flows.admin().run(run.id()).orElseThrow().status()).isEqualTo(RunStatus.COMPENSATION_FAILED);
    }

    @Test
    void cancelResumesARunThatGaveUpCompensating() {
        AtomicBoolean broken = new AtomicBoolean(true);
        AtomicInteger undone = new AtomicInteger();
        body.set((flow, id) -> {
            flow.run("reserve", () -> {});
            flow.compensate("release", () -> {
                if (broken.get()) {
                    throw new IllegalStateException("downstream down");
                }
                undone.incrementAndGet();
            });
            throw new IllegalStateException("boom");
        });

        RunHandle<String> run = flows.start(SagaWorkflow.class, "cancel-comp-failed", "x");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPENSATION_FAILED);

        broken.set(false);
        assertThat(run.cancel("give up")).isTrue();
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Cancelled.class);
        assertThat(undone.get()).isEqualTo(1);
    }
}
