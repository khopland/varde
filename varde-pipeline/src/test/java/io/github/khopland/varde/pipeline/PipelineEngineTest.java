package io.github.khopland.varde.pipeline;


import io.github.khopland.varde.TopicRef;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimSender;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeExtension;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link PipelineHandler} topics on the engine: commit, staged pushes, batch contexts and startup checks. */
class PipelineEngineTest {

    static final TopicRef<String> INVOICES_TOPIC = TopicRef.of("invoices", String.class);
    static final TopicRef<String> SYNC_TOPIC = TopicRef.of("sync", String.class);
    static final TopicRef<Void> NOTIFY_KEY_TOPIC = TopicRef.keyOnly("notify-key");
    static final TopicRef<String> AUDIT_PAYLOAD_TOPIC = TopicRef.of("audit-payload", String.class);
    static final TopicRef<String> SUMMARY_BATCH_TOPIC = TopicRef.of("summary-batch", String.class);
    static final TopicRef<String> BATCH_COMMIT_TOPIC = TopicRef.of("batch-commit", String.class);
    static final TopicRef<String> OUTCOME_ATTRIBUTION_TOPIC = TopicRef.of("outcome-attribution", String.class);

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

    private final class AuditSender extends ClaimSender<String> {
        @Override
        protected void send(List<String> messages) {
            if (failSends.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new IllegalStateException("audit down");
            }
            sent.add(List.copyOf(messages));
        }
    }

    private final class InvoiceClaimContext implements ClaimContext {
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

    static final TopicRef<String> FOLLOW_UP = TopicRef.of("follow-up", String.class);
    static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);

    static class FollowUpHandler implements TopicHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return FOLLOW_UP;
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    final class OrdersHandler implements PipelineHandler<String> {
        @Override
        public TopicRef<String> topic() {
            return ORDERS;
        }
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
                    ext.varde().push(FOLLOW_UP, "after-" + task.identifier(), name);
                    return Decision.success();
                })
                .build();
        }
    }

    private final List<String> observedSteps = new CopyOnWriteArrayList<>();

    private PipelineHandler<String> invoicesHandler() {
        return Pipeline.forTopic(INVOICES_TOPIC)
            .configure(opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20)))
            .context(InvoiceClaimContext.class, (_, _) -> new InvoiceClaimContext())
            .withEach((task, ctx) -> {
                if ("skip".equals(task.payload())) {
                    return Decision.filtered("skipped");
                }
                ctx.require(InvoiceClaimContext.class).stage(task, "inv:" + task.payload());
                return Decision.success();
            })
            .build();
    }

    private void registerSyncGroup(Varde.Builder b) {
        b.handler(
            Pipeline.forTopic(SYNC_TOPIC)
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
                .sameKey(NOTIFY_KEY_TOPIC)
                .sameKey(AUDIT_PAYLOAD_TOPIC, (task, ctx) -> "audit:" + ctx.require(task, String.class))
                .push((task, ctx) -> TaskDraft.of(SUMMARY_BATCH_TOPIC, "sum-" + task.identifier(), ctx.require(task, String.class)))
                .build())
            .topic(NOTIFY_KEY_TOPIC, opts -> opts.pollInterval(Duration.ofMillis(20)), task -> {
                notifiedKeys.add(task.identifier());
                return Decision.success();
            })
            .topic(AUDIT_PAYLOAD_TOPIC, opts -> opts.pollInterval(Duration.ofMillis(20)), task -> {
                auditedPayloads.add(task.identifier() + ":" + task.payload());
                return Decision.success();
            })
            .batchTopic(SUMMARY_BATCH_TOPIC, opts -> opts.batchSize(10).pollInterval(Duration.ofMillis(20)), batch -> {
                Map<Long, Decision> out = new LinkedHashMap<>();
                for (Task<String> t : batch) {
                    summaryBatched.add(t.identifier() + ":" + t.payload());
                    out.put(t.id(), Decision.success());
                }
                return out;
            });
    }

    private PipelineHandler<String> batchCommitHandler() {
        return Pipeline.forTopic(BATCH_COMMIT_TOPIC)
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
        return Pipeline.forTopic(OUTCOME_ATTRIBUTION_TOPIC)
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
        .claimContext(ClaimContextRegistration.of(AuditSender.class, (_, _) -> new AuditSender()))
        .handler(new OrdersHandler())
        .handler(invoicesHandler())
        .handler(batchCommitHandler())
        .handler(outcomeAttributionHandler())
        .handler(new FollowUpHandler()))
        .configure(this::registerSyncGroup);

    private void push(String... payloads) {
        ext.varde().pushAll(Arrays.stream(payloads)
            .map(p -> TaskDraft.of(ORDERS, "k-" + p.strip(), p)).toList());
    }

    @Test
    void oneLookupAndOneSendPerBatchAndEverythingElseCommitsWithTheTask() {
        push("a", "b", " ", "unknown");

        ext.tester().drainOnly(ORDERS);

        assertThat(lookups).hasValue(1);
        assertThat(sent).hasSize(1);
        assertThat(sent.getFirst()).containsExactlyInAnyOrder("k-a:name-a", "k-b:name-b");
        assertThat(committed).containsExactlyInAnyOrder("name-a", "name-b");
        VardeAssertions.assertThat(ext)
            .topic(ORDERS)
                .task("k-a").succeeded().andPushed(FOLLOW_UP, "after-k-a").andTopic()
                .task("k-").filteredWithReason("blank").andTopic()
                .task("k-unknown").filteredWithReason("unknown name");
    }

    @Test
    void forTopicPipelineRunsLocalContextCommitHookForSucceededTasksOnly() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(INVOICES_TOPIC, "i-1", "100"),
            TaskDraft.of(INVOICES_TOPIC, "i-2", "skip"),
            TaskDraft.of(INVOICES_TOPIC, "i-3", "200")));

        ext.tester().drainOnly(INVOICES_TOPIC);

        assertThat(invoiceCommitted).containsExactlyInAnyOrder("inv:100", "inv:200");
        VardeAssertions.assertThat(ext).task(INVOICES_TOPIC, "i-2").filteredWithReason("skipped");
    }

    @Test
    void aFailedSendRetriesTheTasksAndNothingCommitsUntilItWorks() {
        failSends.set(1);
        push("a");

        ext.tester().step(ORDERS);
        assertThat(sent).isEmpty();
        assertThat(committed).isEmpty();
        VardeAssertions.assertThat(ext).topic(FOLLOW_UP).hasNoTask("after-k-a");

        ext.tester().drain(ORDERS);
        assertThat(sent).containsExactly(List.of("k-a:name-a"));
        assertThat(committed).containsExactly("name-a");
    }

    @Test
    void startFailsWhenARequiredContextIsNotRegistered() throws SQLException {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).handler(new OrdersHandler()).build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("The handler on topic 'orders' uses")
                .hasStackTraceContaining("AuditSender");
        }

        PipelineHandler<String> missingRequired = Pipeline.forTopic(INVOICES_TOPIC)
            .requireContext(InvoiceClaimContext.class)
            .withEach((_, _) -> Decision.success())
            .build();
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).handler(missingRequired).build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("The handler on topic 'invoices' uses")
                .hasStackTraceContaining("InvoiceClaimContext");
        }
    }

    @Test
    void pipelineBuiltInStepsAndForTopicHandlersWorkEndToEnd() {
        ext.varde().pushAll(List.of(
            TaskDraft.of(SYNC_TOPIC, "k-1", "one-stale"),
            TaskDraft.of(SYNC_TOPIC, "k-1", "one"),
            TaskDraft.of(SYNC_TOPIC, "k-2", " "),
            TaskDraft.of(SYNC_TOPIC, "k-3", "three")));

        ext.tester().drainOnly(SYNC_TOPIC);

        assertThat(syncCommitted).containsExactlyInAnyOrder("k-1=one", "k-3=three");
        VardeAssertions.assertThat(ext).task(SYNC_TOPIC, "k-2").filteredWithReason("blank payload");

        ext.tester().drainOnly(NOTIFY_KEY_TOPIC);
        ext.tester().drainOnly(AUDIT_PAYLOAD_TOPIC);
        ext.tester().drainOnly(SUMMARY_BATCH_TOPIC);

        assertThat(notifiedKeys).containsExactlyInAnyOrder("k-1", "k-3");
        assertThat(auditedPayloads).containsExactlyInAnyOrder("k-1:audit:one", "k-3:audit:three");
        assertThat(summaryBatched).containsExactlyInAnyOrder("sum-k-1:one", "sum-k-3:three");
        assertThat(observedSteps).contains(
            "sync:deduplicate", "sync:blank-check", "sync:normalize", "sync:record-tx",
            "sync:push:notify-key", "sync:push:audit-payload");
    }

    @Test
    void startFailsWhenLocalContextDuplicatesEngineContext() throws SQLException {
        PipelineHandler<String> duplicate = Pipeline.forTopic(INVOICES_TOPIC)
            .context(AuditSender.class, (_, _) -> new AuditSender())
            .withEach((_, _) -> Decision.success())
            .build();
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource())
                 .claimContext(ClaimContextRegistration.of(AuditSender.class, (_, _) -> new AuditSender()))
                 .handler(duplicate)
                 .build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("Duplicate ClaimContext binding")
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
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-1", "alpha"),
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-2", "early-skip"),
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-3", "late-skip"),
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-4", "beta")));

        ext.tester().drainOnly(BATCH_COMMIT_TOPIC);

        // One batch commit call with only the two tasks that survived both early-skip and late-skip
        assertThat(batchCommitCalls).hasSize(1);
        assertThat(batchCommitCalls.getFirst()).containsExactlyInAnyOrder("bc-1=ALPHA", "bc-4=BETA");
        VardeAssertions.assertThat(ext)
            .topic(BATCH_COMMIT_TOPIC)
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
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-5", "gamma"),
            TaskDraft.of(BATCH_COMMIT_TOPIC, "bc-6", "bad-commit")));

        ext.tester().step(BATCH_COMMIT_TOPIC);

        // First attempted as a 2-task batch, then fell back to 1-task commits
        assertThat(batchCommitCalls).hasSize(3);
        assertThat(batchCommitCalls.getFirst()).hasSize(2);
        VardeAssertions.assertThat(ext).task(BATCH_COMMIT_TOPIC, "bc-5").succeeded();
        assertThat(ext.tester().task(BATCH_COMMIT_TOPIC, "bc-6").completedAt()).isNull();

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
            TaskDraft.of(OUTCOME_ATTRIBUTION_TOPIC, "oa-blank", " "),
            TaskDraft.of(OUTCOME_ATTRIBUTION_TOPIC, "oa-suspend", "suspend"),
            TaskDraft.of(OUTCOME_ATTRIBUTION_TOPIC, "oa-fail", "fail"),
            TaskDraft.of(OUTCOME_ATTRIBUTION_TOPIC, "oa-ok", "ok")));

        ext.tester().step(OUTCOME_ATTRIBUTION_TOPIC);
        // Advance clock past retry backoff so oa-fail hits dead-letter on its 2nd attempt
        ext.tester().advanceClock(Duration.ofMinutes(1));
        ext.tester().step(OUTCOME_ATTRIBUTION_TOPIC);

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
            .topic(OUTCOME_ATTRIBUTION_TOPIC)
                .task("oa-fail").deadLettered()
                    .withErrorContaining("[step:call-api] ")
                    .withErrorContaining("upstream 503")
                    .andTopic()
                .task("oa-ok").succeeded();
    }
}
