package io.github.khopland.varde.workflow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Edge-case tests for batch fallback, prefetch across sleep, awaitAny, mapParallel, onError, compensation revival, and PublishedFeed. */
final class WorkflowEdgeCasesTest {

    record Go(String label) {}
    record LookupTable(Map<String, String> values) {}

    interface OrderEvents extends PublishedFeed<String> {}

    interface TxFallbackFlow extends WorkflowSpec<String, String> {}
    interface PrefetchSleepFlow extends WorkflowSpec<String, String> {}
    interface AwaitAnyFlow extends WorkflowSpec<String, String> {}
    interface MapParallelFlow extends WorkflowSpec<List<String>, List<String>> {}
    interface OnErrorFlow extends WorkflowSpec<String, String> {}
    interface CompReviveFlow extends WorkflowSpec<String, String> {}
    interface AsyncChildParentFlow extends WorkflowSpec<String, String> {}
    interface SlowChildFlow extends WorkflowSpec<String, String> {}
    interface FeedBridgeFlow extends WorkflowSpec<String, String> {}
    interface StatefulFlow extends WorkflowSpec<String, String> {}

    record Progress(int percent) {}

    record Lock(String owner) {}

    private static final Workflow.Key<String> ITEM = Workflow.Key.of("item", String.class);
    private static final Workflow.Key<List<String>> MAPPED =
        Workflow.Key.of("mapped", new TypeRef<List<String>>() {});

    private final AtomicInteger prefetchCalls = new AtomicInteger();
    private final AtomicBoolean failComp = new AtomicBoolean(true);
    private final List<String> compLog = new CopyOnWriteArrayList<>();
    private final List<String> feedSent = new CopyOnWriteArrayList<>();
    private final List<String> feedRefusals = new CopyOnWriteArrayList<>();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .publish(FeedPublication.of(OrderEvents.class).to("mem", events -> events.forEach(e -> feedSent.add(e.value()))))
        .build();
    private final OrderEvents orderEvents = feeds.publisher(OrderEvents.class);

    private final VardeWorkflows workflows = VardeWorkflows.of(
        // 1. transactBatch fallback: batch throws if any run input is "BAD"; 1-by-1 lets good runs commit
        Workflow.forSpec(TxFallbackFlow.class)
            .configure(opts -> opts.batchSize(10).retryPolicy(RetryPolicy.none()))
            .transactBatch("save", String.class, (conn, runs, _) -> {
                for (Workflow.Run<String> r : runs) {
                    if ("BAD".equals(r.input())) {
                        throw new IllegalStateException("bad row");
                    }
                }
                Map<UUID, String> out = new HashMap<>();
                for (Workflow.Run<String> r : runs) {
                    out.put(r.id(), "saved:" + r.input());
                }
                return out;
            })
            .returns(String.class),

        // 2. prefetch across a sleep: waking runs must still see prefetched batch data
        Workflow.forSpec(PrefetchSleepFlow.class)
            .prefetch("lookup", (_, ctx) -> {
                prefetchCalls.incrementAndGet();
                ctx.register(LookupTable.class, new LookupTable(Map.of("k", "V")));
            })
            .sleep("nap", Duration.ofMinutes(5))
            .step("use-lookup", String.class, (run, ctx) ->
                run.input() + ":" + ctx.require(LookupTable.class).values().get("k"))
            .returns(String.class),

        // 3. awaitAny: signal vs timer
        Workflow.forSpec(AwaitAnyFlow.class)
            .awaitAny("wait", Wait.signal(Go.class), Wait.timer(Duration.ofHours(1)))
            .returns((run, ctx) -> switch (ctx.require(run, WaitResult.class)) {
                case WaitResult.Signalled s -> "SIG:" + s.payload(Go.class).label();
                case WaitResult.TimedOut _ -> "TIMEOUT";
            }),

        // 4. mapParallel collecting ordered results without shadowing outer String
        Workflow.forSpec(MapParallelFlow.class)
            .step("outer", String.class, (_, _) -> "OUTER")
            .mapParallel("upper", (run, _) -> run.input(), ITEM, MAPPED,
                (run, ctx) -> ctx.require(run, String.class) + ":" + ctx.require(run, ITEM).toUpperCase(java.util.Locale.ROOT))
            .returns(MAPPED),

        // 5. onError catches terminal failure and recovers
        Workflow.forSpec(OnErrorFlow.class)
            .configure(opts -> opts.retryPolicy(RetryPolicy.none()))
            .step("flaky", String.class, (_, _) -> { throw new IllegalStateException("boom"); })
                .onError((run, _, err) -> WorkflowDecision.complete("RECOVERED:" + err.message()))
            .returns(String.class),

        // 6. Compensation failure + revive
        Workflow.forSpec(CompReviveFlow.class)
            .configure(opts -> opts.retryPolicy(RetryPolicy.none()))
            .doStep("s1", (_, _) -> compLog.add("s1"))
                .compensate("u1", (_, _) -> {
                    if (failComp.get()) {
                        throw new IllegalStateException("undo failed");
                    }
                    compLog.add("u1-ok");
                })
            .doStep("fail", (_, _) -> { throw new IllegalStateException("forward failed"); })
            .build(),

        // 7. Async child (startChild + awaitChild) + cancel propagation
        Workflow.forSpec(SlowChildFlow.class)
            .await("go", Go.class)
            .returns((run, ctx) -> "child:" + ctx.require(run, Go.class).label()),

        Workflow.forSpec(AsyncChildParentFlow.class)
            .startChild("spawn", SlowChildFlow.class, (run, _) -> run.input())
            .awaitChild("join", "spawn")
            .returns(String.class),

        // 8. PublishedFeed refusal outside transact + exact-once inside transact
        Workflow.forSpec(StatefulFlow.class)
            .publish("lock", (_, _) -> new Lock("me"))
            .publish("half", (_, _) -> new Progress(50))
            .clearState(Lock.class)
            .returns((_, _) -> "done"),
        Workflow.forSpec(FeedBridgeFlow.class)
            .doStep("refuse-check", (_, _) -> {
                try {
                    orderEvents.append("k", "bad");
                } catch (IllegalStateException e) {
                    feedRefusals.add(e.getMessage());
                }
            })
            .transactVoid("emit", (conn, run, _) -> orderEvents.on(conn).append(run.businessKey(), "emitted:" + run.input()))
            .returns((run, _) -> run.input())
    );

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(feeds)
            .configure(workflows));

    @Test
    void transactBatchFallsBackToSingleRunWhenOneRunFails() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> good1 = tester.start(TxFallbackFlow.class, "g1", "OK1");
        RunHandle<String> bad = tester.start(TxFallbackFlow.class, "b1", "BAD");
        RunHandle<String> good2 = tester.start(TxFallbackFlow.class, "g2", "OK2");
        tester.driveAll();

        assertThat(good1.outcome()).contains(new RunOutcome.Completed<>("saved:OK1"));
        assertThat(good2.outcome()).contains(new RunOutcome.Completed<>("saved:OK2"));
        assertThat(bad.outcome().orElseThrow()).isInstanceOf(RunOutcome.Failed.class);
    }

    @Test
    void prefetchReRunsAfterSleepForWakingRuns() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(PrefetchSleepFlow.class, "pf-1", "hello");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.WAITING);
        assertThat(prefetchCalls.get()).isEqualTo(1);

        tester.advance(Duration.ofMinutes(10));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("hello:V"));
        assertThat(prefetchCalls.get()).isEqualTo(2);
    }

    @Test
    void awaitAnyResolvesSignalOrTimeout() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> r1 = tester.start(AwaitAnyFlow.class, "aa-sig", "1");
        assertThat(tester.drive(r1)).isEqualTo(RunStatus.WAITING);
        r1.signal(new Go("yes"));
        assertThat(tester.runToEnd(r1)).isEqualTo(new RunOutcome.Completed<>("SIG:yes"));

        RunHandle<String> r2 = tester.start(AwaitAnyFlow.class, "aa-to", "2");
        assertThat(tester.runToEnd(r2)).isEqualTo(new RunOutcome.Completed<>("TIMEOUT"));
    }

    @Test
    void mapParallelPreservesOrderWithoutShadowingOuterContext() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<List<String>> run = tester.start(MapParallelFlow.class, "mp-1", List.of("a", "b", "c"));
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>(List.of("OUTER:A", "OUTER:B", "OUTER:C")));
    }

    @Test
    void onErrorRecoversFromTerminalStepFailure() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(OnErrorFlow.class, "oe-1", "x");
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("RECOVERED:boom"));
    }

    @Test
    void compensationFailedCanBeRevivedAndCompleted() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(CompReviveFlow.class, "cr-1", "x");
        assertThat(tester.drive(run)).isEqualTo(RunStatus.COMPENSATION_FAILED);

        failComp.set(false);
        assertThat(workflows.admin().revive(run.id())).isTrue();
        assertThat(tester.runToEnd(run)).isInstanceOf(RunOutcome.Failed.class);
        assertThat(compLog).containsExactly("s1", "u1-ok");
    }

    @Test
    void asyncChildPropagatesCancellationFromParent() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> parent = tester.start(AsyncChildParentFlow.class, "p-1", "in");
        assertThat(tester.drive(parent)).isEqualTo(RunStatus.WAITING);
        List<WorkflowAdmin.RunInfo> kids = workflows.admin().children(parent.id());
        assertThat(kids).hasSize(1);
        assertThat(kids.getFirst().status()).isEqualTo(RunStatus.WAITING);

        assertThat(parent.cancel("user abort")).isTrue();
        tester.driveAll();
        assertThat(parent.status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(workflows.admin().run(kids.getFirst().id()).orElseThrow().status()).isEqualTo(RunStatus.CANCELLED);
    }

    @Test
    void aParentHearsThatItsChildWasTerminated() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> parent = tester.start(AsyncChildParentFlow.class, "p-2", "in");
        assertThat(tester.drive(parent)).isEqualTo(RunStatus.WAITING);
        WorkflowAdmin.RunInfo child = workflows.admin().children(parent.id()).getFirst();

        assertThat(workflows.admin().terminate(child.id(), "stuck supplier")).isTrue();
        assertThat(workflows.admin().terminate(child.id(), "again")).as("a finished run").isFalse();
        tester.driveAll();
        assertThat(parent.outcome().orElseThrow()).isInstanceOfSatisfying(RunOutcome.Failed.class,
            failed -> assertThat(failed.error().message()).contains("stuck supplier"));
    }

    @Test
    void theDetailsOfARunHaveItsStateAndOutput() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(StatefulFlow.class, "s-1", "in");
        tester.runToEnd(run);

        WorkflowAdmin.RunDetails details = workflows.admin().details(run.id()).orElseThrow();
        assertThat(details.state()).extracting(WorkflowAdmin.StateEntry::stateKey)
            .as("what was cleared again is not shown").containsExactly("progress");
        assertThat(details.payloads()).containsKeys("input", "output", "state/progress");
        assertThat(new String(details.payloads().get("output"), StandardCharsets.UTF_8)).isEqualTo("\"done\"");
    }

    @Test
    void aRunThatDoesNotExistCannotBeShownOrChanged() {
        WorkflowAdmin admin = workflows.admin();
        UUID nobody = new UUID(0, 1);
        assertThat(admin.run(nobody)).isEmpty();
        assertThat(admin.details(nobody)).isEmpty();
        assertThat(admin.cancel(nobody, null)).isFalse();
        assertThat(admin.terminate(nobody, null)).isFalse();
        assertThat(admin.revive(nobody)).isFalse();
        assertThat(admin.retryFromFailure(nobody)).isFalse();
        assertThat(admin.rerunFromStart(nobody)).isFalse();
        assertThat(admin.resetToStep(nobody, "step")).isFalse();
    }

    @Test
    void aRunIsNotResetToAStepThatItNeverReached() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(StatefulFlow.class, "s-2", "in");
        tester.runToEnd(run);
        WorkflowAdmin.RunInfo before = workflows.admin().run(run.id()).orElseThrow();
        assertThat(workflows.admin().resetToStep(run.id(), "no-such-step")).isFalse();
        assertThat(workflows.admin().run(run.id())).contains(before);
    }

    @Test
    void publishedFeedRefusesBareAppendAndCommitsInsideTransact() {
        WorkflowTester tester = WorkflowTester.of(workflows, ext.tester());
        RunHandle<String> run = tester.start(FeedBridgeFlow.class, "fb-1", "ok");
        assertThat(tester.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("ok"));
        assertThat(feedRefusals).hasSize(1);

        feeds.sink(OrderEvents.class, "mem").pollNow();
        try (var _ = ext.tester().claimOnly("feed.order-events-to-mem")) {
            ext.tester().awaitIdle();
        }
        assertThat(feedSent).containsExactly("emitted:ok");
    }

    @Test
    void expiredRunsAreDeletedHoweverManyThereAre() throws Exception {
        try (Connection conn = ext.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("INSERT INTO varde.workflow_run (id, workflow_name, business_key, version, outcome, status, expires_at,"
                + " input_type, input, updated_at) SELECT gen_random_uuid(), 'x', 'old' || i, 1, 3, 3, now() - interval '1 day', 'text',"
                + " '\\x00', now() FROM generate_series(1, 2500) i");
            ext.tester().advanceClock(Duration.ofMinutes(2)); // to the first time that a node looks
            for (int message = 0; message < 3; message++) {
                workflows.start(AwaitAnyFlow.class, "k" + message, "x");
                WorkflowTester.of(workflows, ext.tester()).driveAll();
            }
            try (ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.workflow_run WHERE workflow_name = 'x'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
            }
        }
    }
}
