package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.steps.Mode;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.Steps;
import io.github.khopland.varde.steps.SupplementException;
import io.github.khopland.varde.steps.TaskKey;
import org.junit.jupiter.api.Test;

class CoreQuickWinsTest {

    @Test
    void deadlineGuardRemovesCancelledFutureFromSchedulerQueueImmediately() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, r ->
            Thread.ofPlatform().daemon(true).name("test-deadline").unstarted(r));
        scheduler.setRemoveOnCancelPolicy(true);
        try {
            BatchDeadline deadline = new BatchDeadline(Duration.ofHours(1), InstantSource.system());
            for (int i = 0; i < 100; i++) {
                try (DeadlineGuard _ = new DeadlineGuard(scheduler, deadline, List.of())) {
                    // complete immediately
                }
            }
            assertThat(scheduler.getQueue()).isEmpty();
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void transientSqlInspectsNextExceptionAndJdbcTransientSubclasses() {
        SQLException outer = new SQLException("batch error", "22000");
        outer.setNextException(new SQLException("deadlock", "40P01"));
        assertThat(TransientSql.isTransient(outer)).isTrue();

        assertThat(TransientSql.isTransient(new SQLTransientConnectionException("pool timeout"))).isTrue();
        assertThat(TransientSql.isTransient(new SQLTransactionRollbackException("tx rollback"))).isTrue();
        assertThat(TransientSql.isTransient(new SQLException("syntax error", "42601"))).isFalse();
    }

    @Test
    void compositeObserverClosesAllScopesAndDeliversEventsWhenOneThrows() {
        List<String> closed = new ArrayList<>();
        List<String> events = new ArrayList<>();

        VardeObserver first = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return () -> closed.add("first");
            }

            @Override
            public void onPush(String topic, PushResult.Status status) {
                events.add("first");
                throw new IllegalStateException("first-boom");
            }
        };
        VardeObserver second = new VardeObserver() {
            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return () -> {
                    closed.add("second");
                    throw new IllegalStateException("second-close-boom");
                };
            }

            @Override
            public void onPush(String topic, PushResult.Status status) {
                events.add("second");
            }
        };

        VardeObserver composite = VardeObserver.composite(List.of(first, second));
        VardeObserver.Scope scope = composite.openExecutionScope(null, Map.of());
        assertThatThrownBy(scope::close)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("second-close-boom");
        // First scope must still be closed even though second threw on close
        assertThat(closed).containsExactly("second", "first");

        assertThatThrownBy(() -> composite.onPush("t", PushResult.Status.ENQUEUED))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("first-boom");
        // Second observer must still receive the event even though first threw
        assertThat(events).containsExactly("first", "second");
    }

    @Test
    void pipelineConcurrentlyCancelsSiblingsAndStopsSubmittingOnSupplementException() {
        TaskKey<String> key = TaskKey.of("k");
        CountDownLatch siblingStarted = new CountDownLatch(1);
        AtomicBoolean siblingInterrupted = new AtomicBoolean();
        AtomicInteger startedCount = new AtomicInteger();

        Pipeline<String> pipeline = Pipeline.<String>builder()
            .withEach(Mode.concurrent(2), Steps.<String>each((task, sup) -> {
                int idx = startedCount.incrementAndGet();
                if (idx == 1) {
                    siblingStarted.countDown();
                    try {
                        Thread.sleep(Duration.ofSeconds(10));
                    } catch (InterruptedException e) {
                        siblingInterrupted.set(true);
                        Thread.currentThread().interrupt();
                    }
                    return Decision.success();
                }
                if (idx == 2) {
                    siblingStarted.await(5, TimeUnit.SECONDS);
                    // Put twice to trigger SupplementException
                    sup.put(key, "a");
                    sup.put(key, "b");
                }
                return Decision.success();
            }).provides(key))
            .build();

        List<Task<String>> tasks = List.of(
            stubTask(1, "t1"),
            stubTask(2, "t2"),
            stubTask(3, "t3"),
            stubTask(4, "t4"),
            stubTask(5, "t5")
        );

        long startNanos = System.nanoTime();
        assertThatThrownBy(() -> pipeline.run(tasks))
            .isInstanceOf(SupplementException.class);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);

        assertThat(siblingInterrupted.get()).isTrue();
        assertThat(elapsed).isLessThan(Duration.ofSeconds(3));
        assertThat(startedCount.get()).isLessThan(tasks.size());
    }

    private static Task<String> stubTask(long id, String identifier) {
        return new Task<>() {
            @Override public long id() { return id; }
            @Override public String topic() { return "test"; }
            @Override public String identifier() { return identifier; }
            @Override public String payload() { return identifier; }
            @Override public Map<String, String> headers() { return Map.of(); }
            @Override public Long parentId() { return null; }
            @Override public Long rootId() { return null; }
            @Override public int claimToken() { return 1; }
            @Override public int failures() { return 0; }
            @Override public Instant createdAt() { return Instant.EPOCH; }
            @Override public Instant deadline() { return Instant.MAX; }
            @Override public Instant extendDeadline(Duration atLeast) { return Instant.MAX; }
            @Override public boolean isCancelRequested() { return false; }
            @Override public void reportProgress(int percent, String message) {}
            @Override public void onCommit(io.github.khopland.varde.CommitHook hook) {}
            @Override public <C> void push(io.github.khopland.varde.TaskDraft<C> draft) {}
            @Override public <C> void pushAll(List<io.github.khopland.varde.TaskDraft<C>> drafts) {}
            @Override public void pushBatch(io.github.khopland.varde.BatchDraft batch) {}
            @Override public VardeObserver.Scope openScope() { return VardeObserver.Scope.NOOP; }
        };
    }
}
