package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.ForwardingTask;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link ExtensionHarness} push interception and task/batch decoration. */
class ExtensionHarnessTest {

    static final TopicRef<String> ORDERS_TOPIC = TopicRef.of("orders", String.class);

    static final TopicRef<String> AUDIT_TOPIC = TopicRef.of("audit", String.class);

    @Test
    void pushRunsInterceptorsInOrderForRegisteredAndUnregisteredTopics() {
        AtomicReference<@Nullable TopicOptions> registeredOpts = new AtomicReference<>();
        AtomicReference<@Nullable TopicOptions> unregisteredOpts = new AtomicReference<>();

        TopicExtension first = new TopicExtension() {
            @Override
            public String name() {
                return "first";
            }

            @Override
            public boolean appliesTo(String topic, TopicOptions options) {
                return false; // pushInterceptor does not consult appliesTo
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                if ("orders".equals(topic)) {
                    registeredOpts.set(options);
                } else if ("audit".equals(topic)) {
                    unregisteredOpts.set(options);
                }
                return (draft, ctx) -> draft.toBuilder()
                    .header("step", ctx.isChild() ? "child:" + ctx.parentId() : "producer")
                    .build();
            }
        };

        TopicExtension second = new TopicExtension() {
            @Override
            public String name() {
                return "second";
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                return (draft, ctx) -> draft.toBuilder()
                    .header("step", draft.headers().get("step") + "+second")
                    .build();
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(first, second).topic("orders").start()) {
            TaskDraft<String> producerDraft = h.push(TaskDraft.of(ORDERS_TOPIC, "o-1", "pay"));
            assertThat(producerDraft.headers()).containsEntry("step", "producer+second");
            assertThat(registeredOpts.get()).isNotNull();

            TaskDraft<String> childDraft = h.push(
                TaskDraft.of(AUDIT_TOPIC, "a-1", "log"),
                new PushInterceptor.PushContext(42L, 7L)
            );
            assertThat(childDraft.headers()).containsEntry("step", "child:42+second");
            assertThat(unregisteredOpts.get()).isNull();
        }
    }

    @Test
    void pushRejectsTopicChangeAndPropagatesExceptions() {
        TopicExtension topicSwitcher = new TopicExtension() {
            @Override
            public String name() {
                return "switcher";
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                return (draft, ctx) -> TaskDraft.of(AUDIT_TOPIC, draft.identifier(), "wrong");
            }
        };

        TopicExtension rejector = new TopicExtension() {
            @Override
            public String name() {
                return "rejector";
            }

            @Override
            public PushInterceptor pushInterceptor(String topic, @Nullable TopicOptions options) {
                return (draft, ctx) -> {
                    throw new IllegalArgumentException("missing tenant");
                };
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(topicSwitcher).start()) {
            assertThatThrownBy(() -> h.push(TaskDraft.of(ORDERS_TOPIC, "o-1", "pay")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not change a draft's topic");
        }

        try (ExtensionHarness h = ExtensionHarness.of(rejector).start()) {
            assertThatThrownBy(() -> h.push(TaskDraft.of(ORDERS_TOPIC, "o-1", "pay")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("missing tenant");
        }
    }

    @Test
    void runSupportsTaskDecorationAndValidatesIdentity() {
        TopicExtension decorator = new TopicExtension() {
            @Override
            public String name() {
                return "decorator";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> next.proceed(new ForwardingTask<String>() {
                    @Override
                    protected Task<?> delegate() {
                        return task;
                    }

                    @Override
                    public @Nullable String payload() {
                        return "dec:" + task.payload();
                    }
                });
            }
        };

        AtomicReference<@Nullable String> seen = new AtomicReference<>();
        try (ExtensionHarness h = ExtensionHarness.of(decorator).topic("orders").start()) {
            Task<String> task = TestTask.of(ORDERS_TOPIC, "k-1", "raw").withId(10L);
            Decision d = h.run("orders", task, t -> {
                seen.set(t.payload());
                return Decision.success();
            });
            assertThat(d).isEqualTo(Decision.success());
            assertThat(seen.get()).isEqualTo("dec:raw");
        }

        TopicExtension badDecorator = new TopicExtension() {
            @Override
            public String name() {
                return "bad";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (task, next) -> next.proceed(TestTask.of(ORDERS_TOPIC, "k-1", "raw").withId(999L));
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(badDecorator).topic("orders").start()) {
            Task<String> task = TestTask.of(ORDERS_TOPIC, "k-1", "raw").withId(10L);
            Decision d = h.run("orders", task, t -> Decision.success());
            assertThat(d).isInstanceOf(Decision.Retry.class);
            assertThat(((Decision.Retry) d).cause()).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void runBatchSupportsDecorationAndValidatesOrderAndSize() {
        TopicExtension decorator = new TopicExtension() {
            @Override
            public String name() {
                return "batch-decorator";
            }

            @Override
            public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
                return (batch, next) -> {
                    List<Task<?>> wrapped = batch.stream()
                        .<Task<?>>map(t -> new ForwardingTask<String>() {
                            @Override
                            protected Task<?> delegate() {
                                return t;
                            }

                            @Override
                            public @Nullable String payload() {
                                return "b:" + t.payload();
                            }
                        })
                        .toList();
                    return next.proceed(wrapped);
                };
            }
        };

        Map<Long, String> seen = new LinkedHashMap<>();
        try (ExtensionHarness h = ExtensionHarness.of(decorator).topic("orders").start()) {
            Task<String> t1 = TestTask.of(ORDERS_TOPIC, "k-1", "p1").withId(1L);
            Task<String> t2 = TestTask.of(ORDERS_TOPIC, "k-2", "p2").withId(2L);
            Map<Long, Decision> res = h.runBatch("orders", List.of(t1, t2), batch -> {
                Map<Long, Decision> out = new LinkedHashMap<>();
                for (Task<String> t : batch) {
                    seen.put(t.id(), String.valueOf(t.payload()));
                    out.put(t.id(), Decision.success());
                }
                return out;
            });
            assertThat(res).containsValues(Decision.success());
            assertThat(seen).containsExactly(Map.entry(1L, "b:p1"), Map.entry(2L, "b:p2"));
        }

        TopicExtension shrinkingDecorator = new TopicExtension() {
            @Override
            public String name() {
                return "shrink";
            }

            @Override
            public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
                return (batch, next) -> next.proceed(batch.subList(0, 1));
            }
        };

        try (ExtensionHarness h = ExtensionHarness.of(shrinkingDecorator).topic("orders").start()) {
            Task<String> t1 = TestTask.of(ORDERS_TOPIC, "k-1", "p1").withId(1L);
            Task<String> t2 = TestTask.of(ORDERS_TOPIC, "k-2", "p2").withId(2L);
            Map<Long, Decision> res = h.runBatch("orders", List.of(t1, t2), batch -> Map.of());
            assertThat(res.get(1L)).isInstanceOf(Decision.Retry.class);
            assertThat(((Decision.Retry) res.get(1L)).cause()).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void runHasTheTaskInScopeForInterceptorsAndTheHandler() {
        List<@Nullable Task<?>> current = new ArrayList<>();
        TopicExtension watching = new TopicExtension() {
            @Override
            public String name() {
                return "watching";
            }

            @Override
            public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
                return (_, next) -> {
                    current.add(TopicScope.current());
                    return next.proceed();
                };
            }
        };
        try (ExtensionHarness h = ExtensionHarness.of(watching).topic("orders").start()) {
            TestTask<String> task = TestTask.of(ORDERS_TOPIC, "k-1", "p1");
            Decision decision = h.run("orders", task, _ -> {
                current.add(TopicScope.current());
                return Decision.next(AUDIT_TOPIC, "done");
            });
            assertThat(decision).isEqualTo(Decision.success());
            assertThat(current).containsExactly(task, task);
            assertThat(task.stagedPushes(AUDIT_TOPIC)).hasSize(1);
        }
    }

    /** As in the engine, where the task that the decision was meant for would otherwise succeed. */
    @Test
    void runBatchRetriesAllWhenADecisionIsForNoneOfThem() {
        TopicExtension none = () -> "none";
        try (ExtensionHarness h = ExtensionHarness.of(none).topic("orders").start()) {
            Task<String> task = TestTask.of(ORDERS_TOPIC, "k-1", "p1").withId(1L);
            assertThat(h.runBatch("orders", List.of(task), _ -> Map.of(2L, Decision.success())).get(1L))
                .isInstanceOf(Decision.Retry.class);
            assertThat(h.runBatch("orders", List.of(task), _ -> noDecisions()).get(1L)).isInstanceOf(Decision.Retry.class);
            assertThat(h.runBatch("orders", List.of(task), _ -> Map.of()).get(1L)).isEqualTo(Decision.success());
        }
    }

    @SuppressWarnings("NullAway") // what a handler does by mistake
    private static Map<Long, Decision> noDecisions() {
        return null;
    }
}
