package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Observer scopes around batch handlers: one batch scope for a batch of several tasks, a task scope
 * per {@code Pipeline} step through {@link Task#openScope()}, and never two scopes for one task.
 */
class BatchObserverScopeTest {

    static final TopicRef<String> SCOPE_BATCH_TOPIC = TopicRef.of("scope-batch", String.class);
    interface ScopeBatchTopic extends BatchTopicHandler<String> {
        @Override default TopicRef<String> topic() { return SCOPE_BATCH_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> SCOPE_PIPE_TOPIC = TopicRef.of("scope-pipeline", String.class);
    interface ScopePipeTopic extends BatchTopicHandler<String> {
        @Override default TopicRef<String> topic() { return SCOPE_PIPE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.batchSize(10).pollInterval(Duration.ofMillis(20));
        }
    }

    record BatchScope(String topic, List<String> identifiers, List<String> reqIds) {}

    private final List<BatchScope> batchScopes = new CopyOnWriteArrayList<>();
    private final List<String> taskScopes = new CopyOnWriteArrayList<>();
    private final ThreadLocal<@Nullable String> current = new ThreadLocal<>();
    private final ThreadLocal<@Nullable String> pushReqId = new ThreadLocal<>();
    private final List<String> seenInBatchHandler = new CopyOnWriteArrayList<>();
    private final List<String> seenInSteps = new CopyOnWriteArrayList<>();
    private final AtomicInteger batchCalls = new AtomicInteger();

    private final VardeObserver observer = new VardeObserver() {
        @Override
        public PushScope openPushScope(String topic) {
            String reqId = pushReqId.get();
            return PushScope.of(reqId == null ? Map.of() : Map.of("reqId", reqId));
        }

        @Override
        public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
            taskScopes.add(task.identifier());
            String previous = current.get();
            current.set("task:" + systemMeta.get("reqId"));
            return () -> current.set(previous);
        }

        @Override
        public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
            List<String> ids = new ArrayList<>();
            for (Task<?> t : tasks) {
                ids.add(t.identifier());
            }
            List<String> reqIds = new ArrayList<>();
            for (Map<String, String> meta : systemMetas) {
                reqIds.add(meta.get("reqId"));
            }
            batchScopes.add(new BatchScope(topic, ids, reqIds));
            String previous = current.get();
            current.set("batch:" + tasks.size());
            return () -> current.set(previous);
        }
    };

    private final ScopePipeTopic perTaskScopedBatch = tasks -> {
        for (Task<String> task : tasks) {
            try (VardeObserver.Scope _ = task.openScope()) {
                seenInSteps.add(task.identifier() + "=" + current.get());
            }
        }
        Map<Long, Decision> out = new LinkedHashMap<>();
        for (Task<String> task : tasks) {
            try (VardeObserver.Scope _ = task.openScope()) {
                seenInSteps.add(task.identifier() + "~" + current.get());
                out.put(task.id(), Decision.success());
            }
        }
        return out;
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .observer(observer)
        .handler((ScopeBatchTopic) tasks -> {
            batchCalls.incrementAndGet();
            seenInBatchHandler.add(String.valueOf(current.get()));
            Map<Long, Decision> out = new LinkedHashMap<>();
            for (Task<String> t : tasks) {
                out.put(t.id(), Decision.success());
            }
            return out;
        })
        .handler(perTaskScopedBatch));

    private void pushWithReqIds(TopicRef<String> topic, String... identifiers) {
        for (String id : identifiers) {
            pushReqId.set("req-" + id);
            try {
                ext.varde().push(TaskDraft.of(topic, id, id));
            } finally {
                pushReqId.remove();
            }
        }
    }

    @Test
    void batchHandlerOfSeveralTasksRunsInsideOneBatchScopeWithEveryTasksSystemMeta() {
        pushWithReqIds(SCOPE_BATCH_TOPIC, "a", "b", "c");

        ext.tester().drain(SCOPE_BATCH_TOPIC);

        assertThat(batchCalls).hasValue(1);
        assertThat(seenInBatchHandler).containsExactly("batch:3");
        assertThat(batchScopes).hasSize(1);
        BatchScope scope = batchScopes.getFirst();
        assertThat(scope.topic()).isEqualTo("scope-batch");
        assertThat(scope.identifiers()).containsExactlyInAnyOrder("a", "b", "c");
        for (int i = 0; i < scope.identifiers().size(); i++) {
            assertThat(scope.reqIds().get(i)).isEqualTo("req-" + scope.identifiers().get(i));
        }
        assertThat(taskScopes).isEmpty();
    }

    @Test
    void batchOfOneGetsTheTaskScope() {
        pushWithReqIds(SCOPE_BATCH_TOPIC, "solo");

        ext.tester().drain(SCOPE_BATCH_TOPIC);

        assertThat(seenInBatchHandler).containsExactly("task:req-solo");
        assertThat(batchScopes).isEmpty();
        assertThat(taskScopes).containsExactly("solo");
    }

    @Test
    void pipelineStepsRunInsideEachTasksOwnScope() {
        pushWithReqIds(SCOPE_PIPE_TOPIC, "p1", "p2", "p3");

        ext.tester().drain(SCOPE_PIPE_TOPIC);

        assertThat(batchScopes).hasSize(1);
        assertThat(seenInSteps).containsExactlyInAnyOrder(
            "p1=task:req-p1", "p2=task:req-p2", "p3=task:req-p3",
            "p1~task:req-p1", "p2~task:req-p2", "p3~task:req-p3");
        // two withEach steps, one scope per task per step
        assertThat(taskScopes).hasSize(6);
    }

    @Test
    void pipelineOverABatchOfOneDoesNotOpenTheTaskScopeTwice() {
        pushWithReqIds(SCOPE_PIPE_TOPIC, "only");

        ext.tester().drain(SCOPE_PIPE_TOPIC);

        assertThat(seenInSteps).containsExactly("only=task:req-only", "only~task:req-only");
        assertThat(taskScopes).containsExactly("only");
    }
}
