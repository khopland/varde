package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeObserver;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The threads of a handler do their part as the task they belong to. */
class ContextCaptureTest {

    private static final ThreadLocal<String> TRACE = ThreadLocal.withInitial(() -> "none");

    static final TopicRef<String> PARENT_TOPIC = TopicRef.of("capture-parent", String.class);

    static final TopicRef<String> CHILD_TOPIC = TopicRef.of("capture-child", String.class);

    @FunctionalInterface
    private interface Body {
        Decision handle(Task<String> task) throws Exception;
    }

    private record ParentHandler(AtomicReference<Body> body) implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return PARENT_TOPIC; }
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return body.get().handle(task);
        }
    }

    private record Seen(String identifier, @org.jspecify.annotations.Nullable Long parent) {}

    private static final class ChildHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return CHILD_TOPIC; }
        private final List<Seen> seen = new CopyOnWriteArrayList<>();

        @Override
        public Decision handle(Task<String> task) {
            seen.add(new Seen(task.identifier(), task.parentId()));
            return Decision.success();
        }
    }

    private static final VardeObserver TRACING = new VardeObserver() {
        @Override
        public Scope openExecutionScope(Task<?> task, java.util.Map<String, String> systemMeta) {
            TRACE.set(task.identifier());
            return () -> TRACE.remove();
        }

        @Override
        public ContextSnapshot captureContext() {
            String trace = TRACE.get();
            return () -> {
                String before = TRACE.get();
                TRACE.set(trace);
                return () -> TRACE.set(before);
            };
        }
    };

    private final AtomicReference<Body> body = new AtomicReference<>();
    private final ChildHandler children = new ChildHandler();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .configure(b -> b.handler(new ParentHandler(body)).handler(children).observer(TRACING));

    private long run() {
        long id = ext.varde().push(PARENT_TOPIC, "p", "x").taskId();
        ext.tester().drain(PARENT_TOPIC);
        ext.tester().drain(CHILD_TOPIC);
        return id;
    }

    @Test
    void pushesOfThreadsCommitWithTheTask() {
        List<String> traces = new CopyOnWriteArrayList<>();
        body.set(task -> {
            TopicScope.Context context = TopicScope.capture();
            try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 20; i++) {
                    String child = "c-" + i;
                    threads.submit(context.wrap(() -> {
                        traces.add(TRACE.get());
                        // stages on the task, so that nothing is pushed yet
                        assertThat(ext.varde().push(CHILD_TOPIC, child, "x")).isNull();
                    })).get();
                }
            }
            return Decision.success();
        });
        long parent = run();
        VardeAssertions.assertThat(ext).task(PARENT_TOPIC, "p").succeeded();
        assertThat(children.seen).hasSize(20).allSatisfy(seen -> assertThat(seen.parent()).isEqualTo(parent));
        assertThat(traces).hasSize(20).containsOnly("p");
    }

    /** The handler is done by then, and its thread may already have gone on. */
    @Test
    void aCommitHookHasTheContextOfItsHandler() {
        List<String> inHook = new CopyOnWriteArrayList<>();
        body.set(task -> {
            TopicScope.runWithHeader(HeaderKey.TENANT_ID, "acme", () -> task.onCommit(_ ->
                inHook.addAll(List.of(TRACE.get(), String.valueOf(TopicScope.headers().get("tenant-id"))))));
            return Decision.success();
        });
        run();
        VardeAssertions.assertThat(ext).task(PARENT_TOPIC, "p").succeeded();
        assertThat(inHook).containsExactly("p", "acme");
    }

    @Test
    void aThreadGetsBackWhatItHad() throws Exception {
        TopicScope.Context empty = TopicScope.capture();
        TestTask<String> task = TestTask.of("t", "x");
        TopicScope.run(task, () -> {
            TopicScope.Context context = TopicScope.capture();
            assertThat(empty.<String, RuntimeException>call(() -> String.valueOf(TopicScope.headers()))).isEqualTo("{}");
            assertThat(context.wrap(() -> TopicScope.requireCurrent().identifier()).call()).isEqualTo("t");
        });
        assertThat(TopicScope.isBound()).isFalse();
        TopicScope.runWithHeader(HeaderKey.TENANT_ID, "acme", () -> {
            AtomicReference<String> seen = new AtomicReference<>();
            Thread thread = TopicScope.capture().threadFactory(Thread.ofVirtual().factory())
                .newThread(() -> seen.set(TopicScope.headers().get("tenant-id")));
            thread.start();
            thread.join();
            assertThat(seen).hasValue("acme");
            assertThat(empty.<Integer, RuntimeException>call(() -> TopicScope.headers().size())).as("not those of this thread").isZero();
        });
    }

    @Test
    void aThreadThatOutlivesTheAttemptCannotStageAnyMore() throws Exception {
        CountDownLatch ended = new CountDownLatch(1);
        AtomicReference<Throwable> push = new AtomicReference<>();
        AtomicReference<Throwable> hook = new AtomicReference<>();
        AtomicReference<Thread> left = new AtomicReference<>();
        body.set(task -> {
            Thread thread = Thread.ofVirtual().unstarted(TopicScope.capture().wrap(() -> {
                try {
                    assertThat(ended.await(30, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                try {
                    ext.varde().push(CHILD_TOPIC, "late", "x");
                } catch (IllegalStateException e) {
                    push.set(e);
                }
                try {
                    task.onCommit(_ -> {});
                } catch (IllegalStateException e) {
                    hook.set(e);
                }
            }));
            left.set(thread);
            thread.start();
            return Decision.success();
        });
        run();
        ended.countDown();
        left.get().join();
        assertThat(push.get()).hasMessageContaining("after the attempt has ended");
        assertThat(hook.get()).hasMessageContaining("after the attempt has ended");
        assertThat(children.seen).isEmpty();
    }

    /** What is staged while a cursor is saved must commit, with that cursor or with the task, but never get lost. */
    @Test
    void whatThreadsStageDuringSaveCursorIsNotLost() {
        int each = 50;
        body.set(task -> {
            TopicScope.Context context = TopicScope.capture();
            try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int t = 0; t < 4; t++) {
                    String name = "t" + t + "-";
                    threads.submit(context.wrap(() -> {
                        for (int i = 0; i < each; i++) {
                            ext.varde().push(CHILD_TOPIC, name + i, "x");
                        }
                    }));
                }
                for (int i = 0; i < 20; i++) {
                    task.saveCursor(String.valueOf(i));
                }
            }
            return Decision.success();
        });
        run();
        VardeAssertions.assertThat(ext).task(PARENT_TOPIC, "p").succeeded();
        assertThat(children.seen).hasSize(4 * each).extracting(Seen::identifier).doesNotHaveDuplicates();
    }

    @Test
    void anUnboundTaskIsNotCurrent() {
        assertThatThrownBy(() -> TopicScope.capture().<Task<?>, RuntimeException>call(TopicScope::requireCurrent))
            .isInstanceOf(IllegalStateException.class);
    }
}
