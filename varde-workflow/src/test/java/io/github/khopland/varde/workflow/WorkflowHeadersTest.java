package io.github.khopland.varde.workflow;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeTester;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Headers that a run gets from what starts it, and gives to what it starts. */
final class WorkflowHeadersTest {

    interface Parent extends WorkflowSpec<String, String> {}

    interface Child extends WorkflowSpec<String, String> {}

    interface Bulk extends WorkflowSpec<String, String> {}

    @VardeName("headers-start")
    interface StartTopic extends TopicSpec<String> {}

    @VardeName("headers-end")
    interface EndTopic extends TopicSpec<String> {}

    private final EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
    /** The headers that each step or task had. */
    private final Map<String, Map<String, String>> seen = new ConcurrentHashMap<>();
    private final AtomicReference<Varde> varde = new AtomicReference<>();

    private final VardeWorkflows workflows = VardeWorkflows.of(
        Workflow.forSpec(Parent.class).method((input, flow) -> {
            seen.put("parent", flow.headers());
            String child = flow.child("check", Child.class, input);
            flow.push("end", TaskDraft.of(EndTopic.class, "end-" + flow.businessKey(), "x"));
            return child;
        }),
        Workflow.forSpec(Child.class).method((_, flow) -> {
            seen.put("child", flow.headers());
            return flow.step("direct", () -> {
                varde.get().push(EndTopic.class, "direct", "x");
                return flow.header(HeaderKey.TENANT_ID).orElse("none");
            });
        }),
        Workflow.forSpec(Bulk.class).configure(options -> options.batchSize(10))
            .stepBatch("bulk", String.class, (runs, _) -> {
                varde.get().push(EndTopic.class, "bulk-" + runs.size(), "x");
                Map<UUID, String> tenants = new HashMap<>();
                runs.forEach(run -> tenants.put(run.id(), run.header(HeaderKey.TENANT_ID).orElseThrow()));
                return tenants;
            })
            .push("own", (run, ctx) -> TaskDraft.of(EndTopic.class, "own-" + ctx.require(run, String.class), "x"))
            .returns((run, ctx) -> ctx.require(run, String.class)));

    private final Varde engine = Varde.builder(db.dataSource()).migrateSchema(false).configure(workflows)
        .propagateHeaders(HeaderKey.TENANT_ID, HeaderKey.ACTOR_ID)
        .handler(TopicHandler.forTopic(StartTopic.class).handle(this::start))
        .handler(TopicHandler.forTopic(EndTopic.class).handle(this::end))
        .build();
    private final VardeTester tester = VardeTester.of(engine);
    private final WorkflowTester runs = WorkflowTester.of(workflows, tester);

    WorkflowHeadersTest() {
        varde.set(engine);
        tester.setManualProcessing(true);
        engine.start();
    }

    @AfterEach
    void close() {
        tester.close();
        engine.close();
        db.close();
    }

    private Decision start(Task<String> task) {
        workflows.start(Parent.class, "from-task", "in");
        return Decision.success();
    }

    private Decision end(Task<String> task) {
        seen.put(task.identifier(), task.headers());
        return Decision.success();
    }

    @Test
    void headersGoFromATaskToARunItsChildAndTheirTasks() {
        engine.push(TaskDraft.builder(StartTopic.class, "s").payload("x")
            .header(HeaderKey.TENANT_ID, "acme").header("own", "o").build());
        tester.drain(StartTopic.class);
        runs.driveAll();
        tester.drain(EndTopic.class);

        Map<String, String> inherited = Map.of("tenant-id", "acme");
        assertThat(seen).isEqualTo(Map.of(
            "parent", inherited, "child", inherited, "direct", inherited, "end-from-task", inherited));
    }

    @Test
    void aBatchStepPushesOnlyWithWhatItsRunsShare() {
        List<RunHandle<String>> started = List.of(bulk("acme"), bulk("globex"));
        runs.driveAll();
        tester.drain(EndTopic.class);
        assertThat(started).extracting(runs::runToEnd)
            .containsExactly(new RunOutcome.Completed<>("acme"), new RunOutcome.Completed<>("globex"));
        assertThat(seen).containsOnlyKeys("bulk-2", "own-acme", "own-globex");
        assertThat(seen.get("bulk-2")).isEqualTo(Map.of("actor-id", "kari"));
        assertThat(seen.get("own-acme")).isEqualTo(Map.of("actor-id", "kari", "tenant-id", "acme"));
        assertThat(seen.get("own-globex")).isEqualTo(Map.of("actor-id", "kari", "tenant-id", "globex"));
    }

    private RunHandle<String> bulk(String tenant) {
        // the header of the options wins over the one around it
        return TopicScope.callWithHeaders(Map.of("tenant-id", "outer", "actor-id", "kari"), () -> workflows.start(
            Bulk.class, tenant, "x", StartOptions.defaults().header(HeaderKey.TENANT_ID, tenant)));
    }

    @Test
    void snapshotsBundlesAndForksKeepTheHeaders() {
        RunHandle<String> run = TopicScope.callWithHeader(HeaderKey.TENANT_ID, "acme", () -> runs.start(Child.class, "c", "x"));
        assertThat(runs.runToEnd(run)).isEqualTo(new RunOutcome.Completed<>("acme"));

        RunSnapshot snapshot = workflows.admin().snapshot(run.id()).orElseThrow();
        assertThat(RunSnapshot.parse(snapshot.text()).row().headers).isEqualTo(Map.of("tenant-id", "acme"));

        ReproBundle bundle = ReproBundle.fromJson(workflows.admin().exportRepro(run.id()).orElseThrow().toJson());
        assertThat(java.util.Objects.requireNonNull(bundle.workflow()).headers()).isEqualTo(Map.of("tenant-id", "acme"));

        workflows.admin().forkFromStep(run.id(), WorkflowAdmin.ForkOptions.builder().rewindToStep("direct").build());
        seen.clear();
        runs.driveAll();
        assertThat(seen.get("child")).isEqualTo(Map.of("tenant-id", "acme"));
    }

    @Test
    void theInMemoryRunnerGivesHeaders() {
        WorkflowHandler<String, String> code = Workflow.forSpec(Child.class).method(
            (_, flow) -> flow.header(HeaderKey.TENANT_ID).orElse("none"));
        assertThat(Workflow.runner(code).withHeader(HeaderKey.TENANT_ID, "acme").run("k", "x"))
            .isEqualTo(new RunOutcome.Completed<>("acme"));
    }
}
