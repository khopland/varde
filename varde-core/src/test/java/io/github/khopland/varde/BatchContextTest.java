package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.steps.BatchContext;
import io.github.khopland.varde.steps.BatchContextRegistration;
import io.github.khopland.varde.steps.BatchKey;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.PipelineValidationException;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchContextTest {

    interface DocProducer {
        String fetch(String id);
    }

    interface DocConsumer {
        void stageWrite(Task<?> task, String doc);
    }

    static final BatchKey<DocProducer> PRODUCER = BatchKey.of("doc-producer");
    static final BatchKey<DocConsumer> CONSUMER = BatchKey.of("doc-consumer");

    static final class StagedDocContext implements DocProducer, DocConsumer, BatchContext {
        private final Map<Long, String> staged = new LinkedHashMap<>();
        private final List<String> flushed;
        private final List<String> lifecycle;
        private final @Nullable RuntimeException failOnApply;

        StagedDocContext(List<String> flushed, List<String> lifecycle, @Nullable RuntimeException failOnApply) {
            this.flushed = flushed;
            this.lifecycle = lifecycle;
            this.failOnApply = failOnApply;
        }

        @Override
        public String fetch(String id) {
            return "doc:" + id;
        }

        @Override
        public void stageWrite(Task<?> task, String doc) {
            staged.put(task.id(), doc);
        }

        @Override
        public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> decisions) {
            lifecycle.add("apply:doc");
            if (failOnApply != null) {
                throw failOnApply;
            }
            for (Task<?> task : BatchContext.succeededWildcard(tasks, decisions)) {
                String doc = staged.get(task.id());
                if (doc != null) {
                    flushed.add(task.identifier() + "=" + doc);
                }
            }
            return Map.of();
        }

        @Override
        public void close() {
            lifecycle.add("close:doc");
        }
    }

    @Test
    void flushesStagedWritesOnlyForSucceededTasksAndClosesInReverseOrder() throws Exception {
        List<String> flushed = new ArrayList<>();
        List<String> lifecycle = new ArrayList<>();
        BatchKey<BatchContext> secondKey = BatchKey.of("second");

        BatchContextRegistration<StagedDocContext> docReg =
            BatchContextRegistration.of(PRODUCER, CONSUMER, (topic, tasks) ->
                new StagedDocContext(flushed, lifecycle, null));

        BatchContextRegistration<BatchContext> secondReg =
            BatchContextRegistration.of(secondKey, (topic, tasks) -> new BatchContext() {
                @Override
                public Map<Long, Decision> apply(List<? extends Task<?>> t, Map<Long, Decision> d) {
                    lifecycle.add("apply:second");
                    return Map.of();
                }

                @Override
                public void close() {
                    lifecycle.add("close:second");
                }
            });

        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withContext(docReg)
            .withContext(secondReg)
            .requireEach(PRODUCER, CONSUMER, (task, producer, consumer) -> {
                String doc = producer.fetch(task.identifier());
                consumer.stageWrite(task, doc);
                if ("skip".equals(task.payload())) {
                    return Decision.filtered("not applicable");
                }
                return Decision.success();
            })
            .build();

        Task<String> t1 = stubTask(1L, "orders", "id-1", "ok");
        Task<String> t2 = stubTask(2L, "orders", "id-2", "skip");
        Task<String> t3 = stubTask(3L, "orders", "id-3", "ok");

        Pipeline.Result result = pipeline.run(List.of(t1, t2, t3));

        assertThat(result.decision(t1)).isEqualTo(Decision.success());
        assertThat(result.decision(t2)).isInstanceOf(Decision.Filtered.class);
        assertThat(result.decision(t3)).isEqualTo(Decision.success());
        assertThat(flushed).containsExactly("id-1=doc:id-1", "id-3=doc:id-3");
        assertThat(lifecycle).containsExactly("apply:doc", "apply:second", "close:second", "close:doc");
    }

    @Test
    void applyExceptionRetriesSucceededTasksAndSkipsLaterContextFlushes() throws Exception {
        List<String> flushed = new ArrayList<>();
        List<String> lifecycle = new ArrayList<>();
        AtomicInteger secondSucceededCount = new AtomicInteger(-1);
        BatchKey<BatchContext> secondKey = BatchKey.of("second");

        BatchContextRegistration<StagedDocContext> failingReg =
            BatchContextRegistration.of(PRODUCER, CONSUMER, (topic, tasks) ->
                new StagedDocContext(flushed, lifecycle, new IllegalStateException("downstream down")));

        BatchContextRegistration<BatchContext> secondReg =
            BatchContextRegistration.of(secondKey, (topic, tasks) -> new BatchContext() {
                @Override
                public Map<Long, Decision> apply(List<? extends Task<?>> t, Map<Long, Decision> d) {
                    lifecycle.add("apply:second");
                    secondSucceededCount.set(BatchContext.succeededWildcard(t, d).size());
                    return Map.of();
                }

                @Override
                public void close() {
                    lifecycle.add("close:second");
                }
            });

        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withContext(failingReg)
            .withContext(secondReg)
            .requireEach(CONSUMER, (task, consumer) -> {
                consumer.stageWrite(task, "v");
                return "skip".equals(task.payload()) ? Decision.filtered("skip") : Decision.success();
            })
            .build();

        Task<String> t1 = stubTask(1L, "orders", "id-1", "ok");
        Task<String> t2 = stubTask(2L, "orders", "id-2", "skip");

        Pipeline.Result result = pipeline.run(List.of(t1, t2));

        assertThat(result.decision(t1)).isInstanceOf(Decision.Retry.class);
        assertThat(result.decision(t2)).isInstanceOf(Decision.Filtered.class);
        assertThat(secondSucceededCount.get()).isZero();
        assertThat(lifecycle).containsExactly("apply:doc", "apply:second", "close:second", "close:doc");
    }

    @Test
    void fragmentValidationRejectsMissingAndDuplicateContextKeys() {
        Pipeline.Fragment<String> fragment = Pipeline.<String>fragment()
            .requireEach(PRODUCER, (task, p) -> Decision.success())
            .build();

        assertThatThrownBy(() -> fragment.withContexts(List.of()))
            .isInstanceOf(PipelineValidationException.class);

        BatchContextRegistration<StagedDocContext> r1 =
            BatchContextRegistration.of(PRODUCER, (t, tasks) -> new StagedDocContext(List.of(), List.of(), null));
        BatchContextRegistration<StagedDocContext> r2 =
            BatchContextRegistration.of(PRODUCER, (t, tasks) -> new StagedDocContext(List.of(), List.of(), null));

        assertThatThrownBy(() -> fragment.withContexts(List.of(r1, r2)))
            .isInstanceOf(PipelineValidationException.class)
            .hasMessageContaining("duplicate key");
    }

    private static <T> Task<T> stubTask(long id, String topic, String identifier, @Nullable T payload) {
        Instant now = Instant.now();
        return new Task<>() {
            @Override public long id() { return id; }
            @Override public String topic() { return topic; }
            @Override public String identifier() { return identifier; }
            @Override public @Nullable Long parentId() { return null; }
            @Override public @Nullable Long rootId() { return null; }
            @Override public int claimToken() { return 1; }
            @Override public int failures() { return 0; }
            @Override public @Nullable T payload() { return payload; }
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
