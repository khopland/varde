package io.github.khopland.varde;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.steps.BatchContext;
import io.github.khopland.varde.steps.BatchContextRegistration;
import io.github.khopland.varde.steps.BatchKey;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.Steps;
import io.github.khopland.varde.steps.TaskKey;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/**
 * Focused unit tests for {@link Steps#deduplicateByIdentifier} and {@link Pipeline} post-decision hooks
 * ({@link Pipeline.Builder#afterEach} and {@link Pipeline.Builder#finallyStep}).
 */
class PipelinePolishTest {

    interface TestCtx {
        String value();
    }

    private static final TaskKey<String> TAG = TaskKey.of("tag");
    private static final BatchKey<TestCtx> CTX_KEY = BatchKey.of("ctx");

    @Test
    void deduplicateByIdentifierKeepsNewestOrOldestAndPreservesOrder() throws Exception {
        Task<String> a1 = task(1L, "a", "a-old");
        Task<String> b1 = task(2L, "b", "b-only");
        Task<String> a2 = task(3L, "a", "a-mid");
        Task<String> a3 = task(4L, "a", "a-new");

        List<Long> seenNewest = new ArrayList<>();
        Pipeline<String> newest = Pipeline.<String>builder()
            .withBatch(Steps.deduplicateByIdentifier(Steps.Keep.NEWEST))
            .withEach(Mode.SEQUENTIAL, (t, _) -> {
                seenNewest.add(t.id());
                return Decision.success();
            })
            .build();

        Pipeline.Result newestResult = newest.run(List.of(a1, b1, a2, a3));
        assertThat(seenNewest).containsExactly(2L, 4L);
        assertThat(newestResult.decision(a1)).isInstanceOf(Decision.Filtered.class);
        assertThat(newestResult.decision(b1)).isInstanceOf(Decision.Success.class);
        assertThat(newestResult.decision(a2)).isInstanceOf(Decision.Filtered.class);
        assertThat(newestResult.decision(a3)).isInstanceOf(Decision.Success.class);

        List<Long> seenOldest = new ArrayList<>();
        List<String> dupPairs = new ArrayList<>();
        Pipeline<String> oldest = Pipeline.<String>builder()
            .withBatch(Steps.deduplicateByIdentifier(Steps.Keep.OLDEST, (dup, kept) -> {
                dupPairs.add(dup.id() + "->" + kept.id());
                return Decision.filtered("kept-" + kept.id());
            }))
            .withEach(Mode.SEQUENTIAL, (t, _) -> {
                seenOldest.add(t.id());
                return Decision.success();
            })
            .build();

        Pipeline.Result oldestResult = oldest.run(List.of(a1, b1, a2, a3));
        assertThat(seenOldest).containsExactly(1L, 2L);
        assertThat(dupPairs).containsExactly("3->1", "4->1");
        assertThat(oldestResult.decision(a1)).isInstanceOf(Decision.Success.class);
        assertThat(oldestResult.decision(a2)).isEqualTo(Decision.filtered("kept-1"));
        assertThat(oldestResult.decision(a3)).isEqualTo(Decision.filtered("kept-1"));
    }

    @Test
    void afterEachAndFinallyStepRunForAllDecisionsIncludingStoppedTasks() throws Exception {
        Task<String> ok = task(1L, "ok", "ok");
        Task<String> filt = task(2L, "filt", "filt");
        Task<String> retry = task(3L, "retry", "retry");
        Task<String> later = task(4L, "later", "later");
        Task<String> dl = task(5L, "dl", "dl");

        Map<Long, String> afterEachLog = new LinkedHashMap<>();
        List<String> finallyLog = new ArrayList<>();

        Pipeline<String> pipeline = Pipeline.<String>builder()
            .provideEach(TAG, t -> "tag-" + t.identifier())
            .withEach((t, _) -> switch (t.identifier()) {
                case "ok" -> Decision.success();
                case "filt" -> Decision.filtered("skip");
                case "retry" -> Decision.retry(new RuntimeException("transient"));
                case "later" -> Decision.later(Duration.ofSeconds(30));
                case "dl" -> Decision.deadLetter(new IllegalArgumentException("bad"));
                default -> Decision.success();
            })
            .afterEach((t, decision, sup) ->
                afterEachLog.put(t.id(), decision.getClass().getSimpleName() + ":" + sup.find(TAG).orElse("none")))
            .finallyStep((tasks, decisions, sup) -> {
                for (Task<String> t : tasks) {
                    finallyLog.add(t.id() + "=" + decisions.get(t.id()).getClass().getSimpleName()
                        + ":" + sup.find(TAG, t).orElse("none"));
                }
            })
            .build();

        pipeline.run(List.of(ok, filt, retry, later, dl));

        assertThat(afterEachLog).containsExactly(
            Map.entry(1L, "Success:tag-ok"),
            Map.entry(2L, "Filtered:tag-filt"),
            Map.entry(3L, "Retry:tag-retry"),
            Map.entry(4L, "Later:tag-later"),
            Map.entry(5L, "DeadLetter:tag-dl")
        );
        assertThat(finallyLog).containsExactly(
            "1=Success:tag-ok",
            "2=Filtered:tag-filt",
            "3=Retry:tag-retry",
            "4=Later:tag-later",
            "5=DeadLetter:tag-dl"
        );
    }

    @Test
    void postHooksRunAfterBatchContextApplyAndBeforeCloseAndSurviveWithAdditionalContexts() throws Exception {
        List<String> events = new ArrayList<>();

        final class RecordingCtx implements TestCtx, BatchContext {
            @Override
            public String value() {
                return "ctx-val";
            }

            @Override
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
                events.add("ctx:apply");
                return Map.of();
            }

            @Override
            public void close() {
                events.add("ctx:close");
            }
        }

        BatchContextRegistration<RecordingCtx> ctx = BatchContextRegistration.of(
            CTX_KEY,
            (_, _) -> new RecordingCtx()
        );

        Pipeline<String> base = Pipeline.<String>builder()
            .withEach((t, _) -> {
                events.add("step:" + t.id());
                return Decision.filtered("stopped");
            })
            .afterEach((t, d, sup) -> events.add("afterEach:" + t.id() + ":" + d.getClass().getSimpleName()
                + ":" + sup.find(CTX_KEY).map(TestCtx::value).orElse("missing")))
            .finallyStep((_, _, sup) -> events.add("finally:" + sup.find(CTX_KEY).map(TestCtx::value).orElse("missing")))
            .build();

        Pipeline<String> augmented = base.withAdditionalContexts(List.of(ctx));
        augmented.run(List.of(task(10L, "x", "p")));

        assertThat(events).containsExactly(
            "step:10",
            "ctx:apply",
            "afterEach:10:Filtered:ctx-val",
            "finally:ctx-val",
            "ctx:close"
        );
    }

    @Test
    void postHookExceptionsMergeRetryIntoDecisions() throws Exception {
        Task<String> t1 = task(1L, "a", "a");
        Task<String> t2 = task(2L, "b", "b");

        Pipeline<String> afterEachFails = Pipeline.<String>builder()
            .withEach((t, _) -> t.id() == 1L ? Decision.success() : Decision.deadLetter(new IllegalArgumentException("fatal")))
            .afterEach((t, _, _) -> {
                throw new IllegalStateException("audit-down-" + t.id());
            })
            .build();

        Pipeline.Result r1 = afterEachFails.run(List.of(t1, t2));
        assertThat(r1.decision(t1)).isInstanceOf(Decision.Retry.class);
        assertThat(r1.decision(t2)).isInstanceOf(Decision.DeadLetter.class);

        Pipeline<String> finallyFails = Pipeline.<String>builder()
            .withEach((_, _) -> Decision.success())
            .finallyStep((_, _, _) -> {
                throw new IllegalStateException("flush-failed");
            })
            .build();

        Pipeline.Result r2 = finallyFails.run(List.of(t1, t2));
        assertThat(r2.decision(t1)).isInstanceOf(Decision.Retry.class);
        assertThat(r2.decision(t2)).isInstanceOf(Decision.Retry.class);
    }

    private static Task<String> task(long id, String identifier, String payload) {
        Instant now = Instant.now();
        return new Task<>() {
            @Override public long id() { return id; }
            @Override public String topic() { return "test-topic"; }
            @Override public String identifier() { return identifier; }
            @Override public @Nullable Long parentId() { return null; }
            @Override public @Nullable Long rootId() { return null; }
            @Override public int claimToken() { return 1; }
            @Override public int failures() { return 0; }
            @Override public String payload() { return payload; }
            @Override public Map<String, String> headers() { return Map.of(); }
            @Override public Instant createdAt() { return now; }
            @Override public boolean isCancelRequested() { return false; }
            @Override public void reportProgress(int percent, @Nullable String message) {}
            @Override public Instant deadline() { return now.plusSeconds(60); }
            @Override public Instant extendDeadline(Duration atLeast) { return now.plus(atLeast); }
            @Override public void onCommit(CommitHook hook) {}
            @Override public <C> void push(TaskDraft<C> draft) {}
            @Override public <C> void pushAll(List<TaskDraft<C>> drafts) {}
            @Override public void pushBatch(BatchDraft batch) {}
        };
    }
}
