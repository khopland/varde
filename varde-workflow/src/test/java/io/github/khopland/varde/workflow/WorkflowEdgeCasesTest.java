package io.github.khopland.varde.workflow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PublishedFeed;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Compensations that fail, children that end early, published feeds, and what is kept of a run. */
final class WorkflowEdgeCasesTest {

    record Go(String label) {}

    interface OrderEvents extends PublishedFeed<String> {}

    interface CompReviveFlow extends WorkflowSpec<String, String> {}
    interface AsyncChildParentFlow extends WorkflowSpec<String, String> {}
    interface SlowChildFlow extends WorkflowSpec<String, String> {}
    interface FeedBridgeFlow extends WorkflowSpec<String, String> {}
    interface StatefulFlow extends WorkflowSpec<String, String> {}

    record Progress(int percent) {}

    private final AtomicBoolean failComp = new AtomicBoolean(true);
    private final List<String> compLog = new CopyOnWriteArrayList<>();
    private final List<String> feedSent = new CopyOnWriteArrayList<>();
    private final List<String> feedRefusals = new CopyOnWriteArrayList<>();

    private final VardeFeeds feeds = VardeFeeds.builder()
        .publish(FeedPublication.of(OrderEvents.class).to("mem", events -> events.forEach(e -> feedSent.add(e.value()))))
        .build();
    private final OrderEvents orderEvents = feeds.publisher(OrderEvents.class);

    private final VardeWorkflows workflows = VardeWorkflows.of(
        Workflow.forSpec(CompReviveFlow.class)
            .configure(opts -> opts.retryPolicy(RetryPolicy.none()))
            .method((_, flow) -> {
                flow.step("s1", () -> compLog.add("s1"));
                flow.compensate("u1", () -> {
                    if (failComp.get()) {
                        throw new IllegalStateException("undo failed");
                    }
                    compLog.add("u1-ok");
                });
                throw new IllegalStateException("forward failed");
            }),
        Workflow.forSpec(SlowChildFlow.class)
            .method((_, flow) -> "child:" + flow.await("go", Go.class).label()),
        Workflow.forSpec(AsyncChildParentFlow.class)
            .method((input, flow) -> flow.startChild("spawn", SlowChildFlow.class, input).join()),
        Workflow.forSpec(StatefulFlow.class)
            .method((_, flow) -> {
                flow.publish(new Progress(50));
                return "done";
            }),
        Workflow.forSpec(FeedBridgeFlow.class)
            .method((input, flow) -> {
                flow.step("refuse-check", () -> {
                    try {
                        orderEvents.append("k", "bad");
                    } catch (IllegalStateException e) {
                        feedRefusals.add(e.getMessage());
                    }
                });
                flow.transactVoid("emit", conn -> orderEvents.on(conn).append(flow.businessKey(), "emitted:" + input));
                return input;
            }));

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .configure(feeds)
            .configure(workflows));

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
        assertThat(details.state()).extracting(WorkflowAdmin.StateEntry::stateKey).containsExactly("progress");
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
                workflows.start(StatefulFlow.class, "k" + message, "x");
                WorkflowTester.of(workflows, ext.tester()).driveAll();
            }
            try (ResultSet rs = st.executeQuery("SELECT count(*) FROM varde.workflow_run WHERE workflow_name = 'x'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt(1)).isZero();
            }
        }
    }
}
