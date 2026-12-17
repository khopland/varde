package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowParallelTest {

    @VardeName("batch")
    @FunctionalInterface
    interface BatchWorkflow extends WorkflowHandler<List<String>, List<String>> {}

    @VardeName("race")
    @FunctionalInterface
    interface RaceWorkflow extends WorkflowHandler<String, String> {}

    private final AtomicReference<WorkflowHandler<List<String>, List<String>>> batchBody =
        new AtomicReference<>((flow, in) -> in);
    private final AtomicReference<WorkflowHandler<String, String>> raceBody =
        new AtomicReference<>((flow, in) -> in);

    private final VardeFlows flows = VardeFlows.builder()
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
}
