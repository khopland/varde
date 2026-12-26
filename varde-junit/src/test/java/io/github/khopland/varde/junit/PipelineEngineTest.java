package io.github.khopland.varde.junit;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchSender;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHandlers;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link PipelineHandler} topics on the engine: commit, staged pushes, batch contexts and startup checks. */
class PipelineEngineTest {

    interface InvoicesTopic extends TopicSpec<String> {}
    interface SyncTopic extends TopicSpec<String> {}
    interface NotifyKeyTopic extends KeyTopicSpec {}
    interface AuditPayloadTopic extends TopicSpec<String> {}
    interface SummaryBatchTopic extends TopicSpec<String> {}
    interface BatchCommitTopic extends TopicSpec<String> {}
    interface OutcomeAttributionTopic extends TopicSpec<String> {}

    private static final Pipeline.Context.Key<String> NORMALIZED =
        Pipeline.Context.Key.of("normalized", String.class);

    record LoadedNames(Map<String, String> byKey) {
        @Nullable String nameOf(String payload) {
            return byKey.get(payload);
        }
    }

    private final List<List<String>> sent = new CopyOnWriteArrayList<>();
    private final List<String> committed = new CopyOnWriteArrayList<>();
    private final List<String> invoiceCommitted = new CopyOnWriteArrayList<>();
    private final List<String> syncCommitted = new CopyOnWriteArrayList<>();
    private final List<String> notifiedKeys = new CopyOnWriteArrayList<>();
    private final List<String> auditedPayloads = new CopyOnWriteArrayList<>();
    private final List<String> summaryBatched = new CopyOnWriteArrayList<>();
    private final AtomicInteger lookups = new AtomicInteger();
    private final AtomicInteger failSends = new AtomicInteger();
    private final List<List<String>> batchCommitCalls = new CopyOnWriteArrayList<>();
    private final List<TaskEvent.Outcome> recordedOutcomes = new CopyOnWriteArrayList<>();

    private final class AuditSender extends BatchSender<String> {
        @Override
        protected void send(List<String> messages) {
            if (failSends.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new IllegalStateException("audit down");
            }
            sent.add(List.copyOf(messages));
        }
    }

    private final class InvoiceBatchContext implements BatchContext {
        private final Map<Long, String> staged = new LinkedHashMap<>();

        void stage(Task<String> task, String label) {
            staged.put(task.id(), label);
        }

        @Override
        public @Nullable CommitHook onCommit(List<? extends Task<?>> succeeded) {
            List<String> labels = succeeded.stream()
                .map(t -> staged.get(t.id()))
                .filter(v -> v != null)
                .toList();
            if (labels.isEmpty()) {
                return null;
            }
            return _ -> invoiceCommitted.addAll(labels);
        }
    }

    static class FollowUpHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    final class OrdersHandler implements PipelineHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.batchSize(10).pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Pipeline<String> pipeline(Pipeline.Builder<String> steps) {
            return steps
                .withEach("validate", (task, _) -> task.payload().isBlank() ? Decision.filtered("blank") : Decision.success())
                .prefetch("lookup", (tasks, ctx) -> {
                    lookups.incrementAndGet();
                    Map<String, String> out = new HashMap<>();
                    for (Task<String> t : tasks) {
                        if (!"unknown".equals(t.payload())) {
                            out.put(t.payload(), "name-" + t.payload());
                        }
                    }
                    ctx.register(LoadedNames.class, new LoadedNames(out));
                })
                .withEach("require-name", (task, ctx) -> ctx.require(LoadedNames.class).nameOf(task.payload()) != null
                    ? Decision.success()
                    : Decision.filtered("unknown name"))
                .sendAtEnd(AuditSender.class, (task, ctx) ->
                    task.identifier() + ":" + ctx.require(LoadedNames.class).nameOf(task.payload()))
                .withEach("commit", (task, ctx) -> {
                    String name = ctx.require(LoadedNames.class).nameOf(task.payload());
                    task.onCommit(_ -> committed.add(name));
                    ext.varde().push(FollowUpHandler.class, "after-" + task.identifier(), name);
                    return Decision.success();
                })
                .build();
        }
    }

    private final List<String> observedSteps = new CopyOnWriteArrayList<>();

    private PipelineHandler<String> invoicesHandler() {
        return Pipeline.forTopic(InvoicesTopic.class)
            .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20)))
            .context(InvoiceBatchContext.class, (_, _) -> new InvoiceBatchContext())
            .withEach((task, ctx) -> {
                if ("skip".equals(task.payload())) {
                    return Decision.filtered("skipped");
                }
                ctx.require(InvoiceBatchContext.class).stage(task, "inv:" + task.payload());
                return Decision.success();
            })
            .build();
    }

    private TopicHandlers syncGroup() {
        return TopicHandlers.of(
            Pipeline.forTopic(SyncTopic.class)
                .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20)))
                .deduplicate()
                .skipIf("blank-check", "blank payload", (task, _) -> task.payload().isBlank())
                .doEach("normalize", (task, ctx) -> ctx.register(task, String.class, task.payload().strip()))
                .onCommit("record-tx", (conn, task, ctx) -> {
                    try (var st = conn.createStatement(); var rs = st.executeQuery("SELECT 1")) {
                        if (rs.next()) {
                            syncCommitted.add(task.identifier() + "=" + ctx.require(task, String.class));
                        }
                    }
                })
                .sameKey(NotifyKeyTopic.class)
                .sameKey(AuditPayloadTopic.class, (task, ctx) -> "audit:" + ctx.require(task, String.class))
                .push((task, ctx) -> TaskDraft.of(SummaryBatchTopic.class, "sum-" + task.identifier(), ctx.require(task, String.class)))
                .build(),
            KeyTopicHandler.forTopic(NotifyKeyTopic.class)
                .configure(opts -> opts.pollInterval(Duration.ofMillis(20)))
                .handle(id -> {
                    notifiedKeys.add(id);
                    return Decision.success();
                }),
            TopicHandler.forTopic(AuditPayloadTopic.class)
                .configure(opts -> opts.pollInterval(Duration.ofMillis(20)))
                .handle(task -> {
                    auditedPayloads.add(task.identifier() + ":" + task.payload());
                    return Decision.success();
                }),
            BatchTopicHandler.forTopic(SummaryBatchTopic.class)
                .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20)))
                .handle(batch -> {
                    Map<Long, Decision> out = new LinkedHashMap<>();
                    for (Task<String> t : batch) {
                        summaryBatched.add(t.identifier() + ":" + t.payload());
                        out.put(t.id(), Decision.success());
                    }
                    return out;
                }));
    }

    private PipelineHandler<String> batchCommitHandler() {
        return Pipeline.forTopic(BatchCommitTopic.class)
            .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(2)))
            .skipIf("early-skip", (task, _) -> "early-skip".equals(task.payload()))
            .doEach("normalize", (task, ctx) -> ctx.register(task, NORMALIZED, task.payload().toUpperCase()))
            .onCommitBatch("write-batch", (conn, tasks, ctx) -> {
                List<String> keys = tasks.stream()
                    .map(t -> t.identifier() + "=" + ctx.require(t, NORMALIZED))
                    .toList();
                batchCommitCalls.add(keys);
                for (Task<String> t : tasks) {
                    if ("bad-commit".equals(t.payload())) {
                        throw new SQLException("simulated batch constraint failure on " + t.identifier());
                    }
                }
                try (var ps = conn.prepareStatement("INSERT INTO batch_commit_audit (id, val) VALUES (?, ?)")) {
                    for (Task<String> t : tasks) {
                        ps.setString(1, t.identifier());
                        ps.setString(2, ctx.require(t, NORMALIZED));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                }
            })
            .skipIf("late-skip", (task, _) -> "late-skip".equals(task.payload()))
            .build();
    }

    private PipelineHandler<String> outcomeAttributionHandler() {
        return Pipeline.forTopic(OutcomeAttributionTopic.class)
            .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(2)))
            .skipIf("blank-check", "blank payload", (task, _) -> task.payload().isBlank())
            .withEach("wait-dep", (task, _) ->
                "suspend".equals(task.payload())
                    ? Decision.suspend("waiting on upstream")
                    : Decision.success())
            .withEach("call-api", (task, _) -> {
                if ("fail".equals(task.payload())) {
                    throw new IllegalStateException("upstream 503");
                }
                return Decision.success();
            })
            .build();
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .observer(new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Outcome outcome) {
                    recordedOutcomes.add(outcome);
                }
            }

            @Override
            public Scope openStepScope(String topic, String stepName) {
                observedSteps.add(topic + ":" + stepName);
                return Scope.NOOP;
            }
        })
        .batchContext(BatchContextRegistration.of(AuditSender.class, (_, _) -> new AuditSender()))
        .handler(new OrdersHandler())
        .handler(invoicesHandler())
        .handler(batchCommitHandler())
        .handler(outcomeAttributionHandler())
        .handlers(syncGroup())
        .handler(new FollowUpHandler()));

    private void push(String... payloads) {
        ext.varde().pushAll(Arrays.stream(payloads)
            .map(p -> TaskDraft.of(OrdersHandler.class, "k-" + p.strip(), p)).toList());
    }

    @Test
    void oneLookupAndOneSendPerBatchAndEverythingElseCommitsWithTheTask() {
        push("a", "b", " ", "unknown");

        ext.tester().drainOnly(OrdersHandler.class);

        assertThat(lookups).hasValue(1);
        assertThat(sent).hasSize(1);
        assertThat(sent.getFirst()).containsExactlyInAnyOrder("k-a:name-a", "k-b:name-b");
        assertThat(committed).containsExactlyInAnyOrder("name-a", "name-b");
        VardeAssertions.assertThat(ext)
            .topic(OrdersHandler.class)
                .task("k-a").succeeded().andPushed(FollowUpHandler.class, "after-k-a").andTopic()
                .task("k-").filteredWithReason("blank").andTopic()
                .task("k-unknown").filteredWithReason("unknown name");
    }

    @Test
    void forTopicPipelineRunsLocalContextCommitHookForSucceededTasksOnly() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(InvoicesTopic.class, "i-1", "100"),
            TaskDraft.of(InvoicesTopic.class, "i-2", "skip"),
            TaskDraft.of(InvoicesTopic.class, "i-3", "200")));

        ext.tester().drainOnly(InvoicesTopic.class);

        assertThat(invoiceCommitted).containsExactlyInAnyOrder("inv:100", "inv:200");
        VardeAssertions.assertThat(ext).task(InvoicesTopic.class, "i-2").filteredWithReason("skipped");
    }

    @Test
    void aFailedSendRetriesTheTasksAndNothingCommitsUntilItWorks() {
        failSends.set(1);
        push("a");

        ext.tester().step(OrdersHandler.class);
        assertThat(sent).isEmpty();
        assertThat(committed).isEmpty();
        VardeAssertions.assertThat(ext).topic(FollowUpHandler.class).hasNoTask("after-k-a");

        ext.tester().drain(OrdersHandler.class);
        assertThat(sent).containsExactly(List.of("k-a:name-a"));
        assertThat(committed).containsExactly("name-a");
    }

    @Test
    void startFailsWhenARequiredContextIsNotRegistered() throws SQLException {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).handler(new OrdersHandler()).build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("The pipeline on topic 'orders' uses")
                .hasStackTraceContaining("AuditSender");
        }

        PipelineHandler<String> missingRequired = Pipeline.forTopic(InvoicesTopic.class)
            .requireContext(InvoiceBatchContext.class)
            .withEach((_, _) -> Decision.success())
            .build();
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).handler(missingRequired).build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("The pipeline on topic 'invoices' uses")
                .hasStackTraceContaining("InvoiceBatchContext");
        }
    }

    @Test
    void pipelineBuiltInStepsAndForTopicHandlersWorkEndToEnd() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(SyncTopic.class, "k-1", "one-stale"),
            TaskDraft.of(SyncTopic.class, "k-1", "one"),
            TaskDraft.of(SyncTopic.class, "k-2", " "),
            TaskDraft.of(SyncTopic.class, "k-3", "three")));

        ext.tester().drainOnly(SyncTopic.class);

        assertThat(syncCommitted).containsExactlyInAnyOrder("k-1=one", "k-3=three");
        VardeAssertions.assertThat(ext).task(SyncTopic.class, "k-2").filteredWithReason("blank payload");

        ext.tester().drainOnly(NotifyKeyTopic.class);
        ext.tester().drainOnly(AuditPayloadTopic.class);
        ext.tester().drainOnly(SummaryBatchTopic.class);

        assertThat(notifiedKeys).containsExactlyInAnyOrder("k-1", "k-3");
        assertThat(auditedPayloads).containsExactlyInAnyOrder("k-1:audit:one", "k-3:audit:three");
        assertThat(summaryBatched).containsExactlyInAnyOrder("sum-k-1:one", "sum-k-3:three");
        assertThat(observedSteps).contains(
            "sync:deduplicate", "sync:blank-check", "sync:normalize", "sync:record-tx",
            "sync:push:notify-key", "sync:push:audit-payload");
    }

    @Test
    void startFailsWhenLocalContextDuplicatesEngineContext() throws SQLException {
        PipelineHandler<String> duplicate = Pipeline.forTopic(InvoicesTopic.class)
            .context(AuditSender.class, (_, _) -> new AuditSender())
            .withEach((_, _) -> Decision.success())
            .build();
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource())
                 .batchContext(BatchContextRegistration.of(AuditSender.class, (_, _) -> new AuditSender()))
                 .handler(duplicate)
                 .build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("Duplicate BatchContext binding")
                .hasStackTraceContaining("AuditSender");
        }
    }

    @Test
    void onCommitBatchRunsOnceOnCompletionConnectionForSucceededTasksOnlyAndFallsBackPerTask() throws SQLException {
        try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS batch_commit_audit (id TEXT PRIMARY KEY, val TEXT NOT NULL)");
            st.execute("TRUNCATE batch_commit_audit");
        }
        batchCommitCalls.clear();

        ext.varde().pushAll(List.of(
            TaskDraft.of(BatchCommitTopic.class, "bc-1", "alpha"),
            TaskDraft.of(BatchCommitTopic.class, "bc-2", "early-skip"),
            TaskDraft.of(BatchCommitTopic.class, "bc-3", "late-skip"),
            TaskDraft.of(BatchCommitTopic.class, "bc-4", "beta")));

        ext.tester().drainOnly(BatchCommitTopic.class);

        // One batch commit call with only the two tasks that survived both early-skip and late-skip
        assertThat(batchCommitCalls).hasSize(1);
        assertThat(batchCommitCalls.getFirst()).containsExactlyInAnyOrder("bc-1=ALPHA", "bc-4=BETA");
        VardeAssertions.assertThat(ext)
            .topic(BatchCommitTopic.class)
                .task("bc-2").filteredWithReason("early-skip").andTopic()
                .task("bc-3").filteredWithReason("late-skip");

        List<String> rows = new java.util.ArrayList<>();
        try (var conn = ext.dataSource().getConnection();
             var st = conn.createStatement();
             var rs = st.executeQuery("SELECT id, val FROM batch_commit_audit ORDER BY id")) {
            while (rs.next()) {
                rows.add(rs.getString(1) + "=" + rs.getString(2));
            }
        }
        assertThat(rows).containsExactly("bc-1=ALPHA", "bc-4=BETA");

        // Per-task fallback when a batch commit fails for one bad task
        batchCommitCalls.clear();
        ext.varde().pushAll(List.of(
            TaskDraft.of(BatchCommitTopic.class, "bc-5", "gamma"),
            TaskDraft.of(BatchCommitTopic.class, "bc-6", "bad-commit")));

        ext.tester().step(BatchCommitTopic.class);

        // First attempted as a 2-task batch, then fell back to 1-task commits
        assertThat(batchCommitCalls).hasSize(3);
        assertThat(batchCommitCalls.getFirst()).hasSize(2);
        VardeAssertions.assertThat(ext).task(BatchCommitTopic.class, "bc-5").succeeded();
        assertThat(ext.tester().task(BatchCommitTopic.class, "bc-6").completedAt()).isNull();

        List<String> afterFallback = new java.util.ArrayList<>();
        try (var conn = ext.dataSource().getConnection();
             var st = conn.createStatement();
             var rs = st.executeQuery("SELECT id, val FROM batch_commit_audit ORDER BY id")) {
            while (rs.next()) {
                afterFallback.add(rs.getString(1) + "=" + rs.getString(2));
            }
        }
        assertThat(afterFallback).containsExactly("bc-1=ALPHA", "bc-4=BETA", "bc-5=GAMMA");
    }

    @Test
    void stepAttributionIsRecordedOnOutcomeEventsAndPersistedErrors() {
        recordedOutcomes.clear();
        ext.varde().pushAll(List.of(
            TaskDraft.of(OutcomeAttributionTopic.class, "oa-blank", " "),
            TaskDraft.of(OutcomeAttributionTopic.class, "oa-suspend", "suspend"),
            TaskDraft.of(OutcomeAttributionTopic.class, "oa-fail", "fail"),
            TaskDraft.of(OutcomeAttributionTopic.class, "oa-ok", "ok")));

        ext.tester().step(OutcomeAttributionTopic.class);
        // Advance clock past retry backoff so oa-fail hits dead-letter on its 2nd attempt
        ext.tester().advanceClock(Duration.ofMinutes(1));
        ext.tester().step(OutcomeAttributionTopic.class);

        var filtered = recordedOutcomes.stream()
            .filter(TaskEvent.Filtered.class::isInstance)
            .map(TaskEvent.Filtered.class::cast)
            .filter(e -> e.run().identifier().equals("oa-blank"))
            .findFirst().orElseThrow();
        assertThat(filtered.step()).isEqualTo("blank-check");

        var suspended = recordedOutcomes.stream()
            .filter(TaskEvent.Suspended.class::isInstance)
            .map(TaskEvent.Suspended.class::cast)
            .filter(e -> e.run().identifier().equals("oa-suspend"))
            .findFirst().orElseThrow();
        assertThat(suspended.step()).isEqualTo("wait-dep");

        var retried = recordedOutcomes.stream()
            .filter(TaskEvent.Retried.class::isInstance)
            .map(TaskEvent.Retried.class::cast)
            .filter(e -> e.run().identifier().equals("oa-fail"))
            .findFirst().orElseThrow();
        assertThat(retried.step()).isEqualTo("call-api");

        var deadLettered = recordedOutcomes.stream()
            .filter(TaskEvent.DeadLettered.class::isInstance)
            .map(TaskEvent.DeadLettered.class::cast)
            .filter(e -> e.run().identifier().equals("oa-fail"))
            .findFirst().orElseThrow();
        assertThat(deadLettered.step()).isEqualTo("call-api");

        VardeAssertions.assertThat(ext)
            .topic(OutcomeAttributionTopic.class)
                .task("oa-fail").deadLettered()
                    .withErrorContaining("[step:call-api] ")
                    .withErrorContaining("upstream 503")
                    .andTopic()
                .task("oa-ok").succeeded();
    }
}
