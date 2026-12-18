package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowParallelTest {

    @VardeName("batch")
    @FunctionalInterface
    interface BatchWorkflow extends WorkflowHandler<List<String>, List<String>> {}

    @VardeName("race")
    @FunctionalInterface
    interface RaceWorkflow extends WorkflowHandler<String, String> {}

    @VardeName("deadline")
    @FunctionalInterface
    interface DeadlineWorkflow extends WorkflowHandler<String, String> {}

    record Ping(String message) {}

    private final AtomicReference<WorkflowHandler<List<String>, List<String>>> batchBody =
        new AtomicReference<>((flow, in) -> in);
    private final AtomicReference<WorkflowHandler<String, String>> raceBody =
        new AtomicReference<>((flow, in) -> in);

    private final AtomicReference<WorkflowHandler<String, String>> deadlineBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
        .handler((DeadlineWorkflow) (flow, in) -> deadlineBody.get().run(flow, in))
        .overrideWorkflowOptions(DeadlineWorkflow.class, o -> o.activationDeadline(Duration.ofMillis(300)))
        .handler((BatchWorkflow) (flow, in) -> batchBody.get().run(flow, in))
        .overrideWorkflowOptions(BatchWorkflow.class, o -> o.retryPolicy(RetryPolicy.standard()))
        .handler((RaceWorkflow) (flow, in) -> raceBody.get().run(flow, in))
        .overrideWorkflowOptions(RaceWorkflow.class, o -> o.retryPolicy(RetryPolicy.none()))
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
    void allRunsBranchesConcurrentlyAndPreservesOrder() {
        CountDownLatch bothStarted = new CountDownLatch(2);
        batchBody.set((flow, in) -> flow.all(List.of(
            b -> b.step("first", () -> {
                bothStarted.countDown();
                assertThat(bothStarted.await(5, TimeUnit.SECONDS)).isTrue();
                return "A";
            }),
            b -> b.step("second", () -> {
                bothStarted.countDown();
                assertThat(bothStarted.await(5, TimeUnit.SECONDS)).isTrue();
                return "B";
            })
        )));

        RunHandle<List<String>> run = tester.start(BatchWorkflow.class, "all-1", List.of());
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(List.of("A", "B")));

        List<FlowAdmin.JournalEntry> journal = flows.admin().journal(run.id());
        assertThat(journal).extracting(FlowAdmin.JournalEntry::branchPath)
            .contains("", "1/0", "1/1");
    }

    @Test
    void mapParallelRespectsMaxConcurrencyAndSurvivesCrashAfterEachStep() {
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();

        batchBody.set((flow, items) -> flow.mapParallel(items, 2, (b, item) -> b.step("process-" + item, () -> {
            int current = inFlight.incrementAndGet();
            peak.accumulateAndGet(current, Math::max);
            try {
                Thread.sleep(20);
                return item.toUpperCase();
            } finally {
                inFlight.decrementAndGet();
            }
        })));

        List<String> items = List.of("a", "b", "c", "d", "e", "f");
        RunHandle<List<String>> run = tester.start(BatchWorkflow.class, "map-1", items);
        assertThat(tester.runToEnd(run))
            .isEqualTo(new RunOutcome.Completed<>(List.of("A", "B", "C", "D", "E", "F")));
        assertThat(peak.get()).isLessThanOrEqualTo(2);

        // Replay safety: crash after every single journal write across branches.
        List<String> crashedOut = tester.crashAfterEachStep(BatchWorkflow.class, "map-crash", List.of("x", "y", "z"));
        assertThat(crashedOut).containsExactly("X", "Y", "Z");
    }

    @Test
    void completedSiblingBranchReplaysWhenAnotherBranchParksOrRetries() {
        AtomicInteger fastRuns = new AtomicInteger();
        AtomicBoolean failSlowOnce = new AtomicBoolean(true);

        batchBody.set((flow, in) -> flow.all(List.of(
            b -> b.step("fast", () -> "fast-" + fastRuns.incrementAndGet()),
            b -> {
                b.sleep(Duration.ofMinutes(10));
                return b.step("slow", () -> {
                    if (failSlowOnce.compareAndSet(true, false)) {
                        throw new IllegalStateException("transient");
                    }
                    return "slow-ok";
                });
            }
        )));

        RunHandle<List<String>> run = tester.start(BatchWorkflow.class, "partial-1", List.of());
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(fastRuns.get()).isEqualTo(1);

        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(List.of("fast-1", "slow-ok")));
        assertThat(fastRuns.get()).isEqualTo(1);
    }

    @Test
    void raceRecordsWinnerAndReplaysDeterministically() {
        AtomicInteger winnerCalls = new AtomicInteger();
        raceBody.set((flow, in) -> {
            String won = flow.race(List.of(
                b -> {
                    b.sleep(Duration.ofHours(1));
                    return b.step("slow", () -> "slow");
                },
                b -> b.step("fast", () -> "fast-" + winnerCalls.incrementAndGet())
            ));
            flow.sleep(Duration.ofMinutes(5));
            return won + ":" + in;
        });

        RunHandle<String> run = tester.start(RaceWorkflow.class, "race-1", "ok");
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("fast-1:ok"));
        assertThat(winnerCalls.get()).isEqualTo(1);
    }

    @Test
    void raceDoesNotWaitForALoserThatIgnoresItsInterrupt() throws Exception {
        CountDownLatch loserStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Throwable> loserEnded = new CompletableFuture<>();
        raceBody.set((flow, in) -> flow.race(List.of(
            b -> {
                try {
                    b.run("stubborn", () -> {
                        loserStarted.countDown();
                        awaitUninterruptibly(release);
                    });
                    throw new AssertionError("recorded a step after the race was decided");
                } catch (Throwable t) {
                    loserEnded.complete(t);
                    throw t;
                }
            },
            b -> b.step("fast", () -> {
                loserStarted.await();
                return "fast";
            })
        )));

        RunHandle<String> run = tester.start(RaceWorkflow.class, "stubborn-loser", "x");
        try {
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("fast"));
        } finally {
            release.countDown();
        }
        assertThat(loserEnded.get(10, TimeUnit.SECONDS)).isInstanceOf(ActivationExit.class);
        assertThat(flows.admin().journal(run.id())).extracting(FlowAdmin.JournalEntry::name)
            .containsExactlyInAnyOrder("race", "fast");
    }

    @Test
    void activationDeadlineEndsABlockWhoseBranchIgnoresItsInterrupt() {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        ThrowingFunction<Flow, String> branch = b -> b.step("hangs-once", () -> {
            if (attempts.incrementAndGet() == 1) {
                awaitUninterruptibly(release);
            }
            return "done";
        });
        deadlineBody.set((flow, in) -> flow.all(List.of(branch)).getFirst());

        RunHandle<String> run = tester.start(DeadlineWorkflow.class, "hanging-branch", "x");
        try {
            assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("done"));
        } finally {
            release.countDown();
        }
        assertThat(attempts.get()).isEqualTo(2);
    }

    @Test
    void branchesWaitingForTheSameSignalEachTakeTheirOwn() {
        CyclicBarrier bothSeeTheFirst = new CyclicBarrier(2);
        ThrowingFunction<Flow, String> branch = b -> {
            AtomicBoolean first = new AtomicBoolean(true);
            return b.await(Ping.class, ping -> {
                if (first.compareAndSet(true, false)) {
                    try {
                        bothSeeTheFirst.await(10, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                }
                return true;
            }, Duration.ofDays(1)).orElseThrow().message();
        };
        batchBody.set((flow, in) -> flow.all(List.of(branch, branch)));

        RunHandle<List<String>> run = tester.start(BatchWorkflow.class, "same-signal", List.of());
        run.signal(new Ping("one"));
        run.signal(new Ping("two"));

        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPLETED);
        assertThat(((RunOutcome.Completed<List<String>>) run.outcome().orElseThrow()).output())
            .containsExactlyInAnyOrder("one", "two");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancelDoesNotRunBlocksTheRunHadNotReached(boolean race) {
        raceBody.set((flow, in) -> {
            flow.sleep(Duration.ofHours(1));
            if (race) {
                flow.race(List.of(_ -> "a", _ -> "b"));
            } else {
                flow.all(List.of());
            }
            return "done";
        });

        RunHandle<String> run = tester.start(RaceWorkflow.class, "cancel-before-block", "x");
        tester.drive(run);
        run.cancel("stop");
        tester.advance(Duration.ofHours(2)); // the replay gets past the timer
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Cancelled.class);
        assertThat(flows.admin().journal(run.id())).extracting(FlowAdmin.JournalEntry::kind)
            .containsExactly(EventKind.TIMER);
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
