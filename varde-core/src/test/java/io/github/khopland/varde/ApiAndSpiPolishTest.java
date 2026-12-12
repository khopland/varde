package io.github.khopland.varde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class ApiAndSpiPolishTest {

    @Test
    void topicOptionsToBuilderPreservesAllFieldsAndAllowsOverrides() {
        TopicOptions original = TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .blockLaneOnDeadLetter(true)
            .retryPolicy(RetryPolicy.standard().attempts(7))
            .concurrency(12)
            .batchSize(25)
            .pollInterval(Duration.ofMillis(120))
            .retention(Retention.allOutcomes(Duration.ofDays(14)).withDeadLetters(Duration.ofDays(30)))
            .settingsVersion(3)
            .batchDeadline(Duration.ofMinutes(10))
            .listeningPollInterval(Duration.ofSeconds(5))
            .build();

        assertThat(original.toBuilder().build()).isEqualTo(original);

        TopicOptions modified = original.toBuilder()
            .concurrency(4)
            .settingsVersion(4)
            .build();
        assertThat(modified.concurrency()).isEqualTo(4);
        assertThat(modified.settingsVersion()).isEqualTo(4);
        assertThat(modified.ordering()).isEqualTo(Ordering.SINGULAR);
        assertThat(modified.batchDeadline()).isEqualTo(Duration.ofMinutes(10));
    }

    @Test
    void taskDraftToBuilderCanReplaceIdentifier() {
        TopicRef<String> topic = TopicRef.of("draft-id-test", String.class);
        TaskDraft<String> original = TaskDraft.builder(topic, "raw-id")
            .payload("hello")
            .priority(5)
            .header("k", "v")
            .build();

        TaskDraft<String> rewritten = original.toBuilder()
            .identifier("tok-123")
            .build();

        assertThat(rewritten.identifier()).isEqualTo("tok-123");
        assertThat(rewritten.payload()).isEqualTo("hello");
        assertThat(rewritten.priority()).isEqualTo((short) 5);
        assertThat(rewritten.headers()).containsEntry("k", "v");

        assertThatThrownBy(() -> original.toBuilder().identifier("   "))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void forwardingTaskDelegatesAndAllowsPayloadTransform() {
        Task<byte[]> wire = new Task<>() {
            @Override public long id() { return 42L; }
            @Override public String topic() { return "enc"; }
            @Override public String identifier() { return "tok"; }
            @Override public Long parentId() { return 7L; }
            @Override public Long rootId() { return 1L; }
            @Override public int claimToken() { return 3; }
            @Override public int failures() { return 2; }
            @Override public byte[] payload() { return new byte[] { 1, 2 }; }
            @Override public Map<String, String> headers() { return Map.of("h", "v"); }
            @Override public Instant createdAt() { return Instant.EPOCH; }
            @Override public boolean isCancelRequested() { return true; }
            @Override public void reportProgress(int percent, String message) {}
            @Override public Instant deadline() { return Instant.MAX; }
            @Override public Instant extendDeadline(Duration atLeast) { return Instant.MAX; }
            @Override public void onCommit(CommitHook hook) {}
            @Override public <C> void push(TaskDraft<C> draft) {}
            @Override public <C> void pushAll(List<TaskDraft<C>> drafts) {}
            @Override public void pushBatch(BatchDraft batch) {}
        };

        Task<String> view = new ForwardingTask<>() {
            @Override protected Task<?> delegate() { return wire; }
            @Override public String payload() { return "decoded"; }
        };

        assertThat(view.id()).isEqualTo(42L);
        assertThat(view.topic()).isEqualTo("enc");
        assertThat(view.identifier()).isEqualTo("tok");
        assertThat(view.parentId()).isEqualTo(7L);
        assertThat(view.rootId()).isEqualTo(1L);
        assertThat(view.claimToken()).isEqualTo(3);
        assertThat(view.failures()).isEqualTo(2);
        assertThat(view.payload()).isEqualTo("decoded");
        assertThat(view.headers()).containsEntry("h", "v");
        assertThat(view.isCancelRequested()).isTrue();
    }

    @Test
    void compositeObserverScopeForwardsOnErrorToAllScopes() {
        List<String> errors = new ArrayList<>();
        VardeObserver first = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return new Scope() {
                    @Override public void onError(Throwable error) { errors.add("first:" + error.getMessage()); }
                    @Override public void close() {}
                };
            }
        };
        VardeObserver second = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return new Scope() {
                    @Override public void onError(Throwable error) {
                        errors.add("second:" + error.getMessage());
                        throw new IllegalStateException("observer bug");
                    }
                    @Override public void close() {}
                };
            }
        };

        VardeObserver composite = VardeObserver.composite(List.of(first, second));
        try (VardeObserver.Scope scope = composite.openExecutionScope(null, Map.of())) {
            scope.onError(new RuntimeException("boom"));
        }
        assertThat(errors).containsExactly("second:boom", "first:boom");
    }
}
