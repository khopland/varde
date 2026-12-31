package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.extension.ClaimContext;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A task while it runs, and the contexts of the batch that it runs in. */
class ActiveTaskHandleTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final List<String> HEARD = new ArrayList<>();
    private static HikariDataSource ds;
    private static VardeEngine engine;
    private final AtomicLong nanos = new AtomicLong();

    /** Hears about scopes, and about events too if it asks for them. */
    private static final class Observer implements VardeObserver {
        private Scope scope(String name) {
            HEARD.add("open " + name);
            return new Scope() {
                @Override
                public void onError(Throwable error) {
                    HEARD.add(name + " " + error.getMessage());
                }

                @Override
                public void close() {
                    HEARD.add("close " + name);
                }
            };
        }

        @Override
        public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
            return scope("task " + task.id() + " " + systemMeta);
        }

        @Override
        public Scope openStepScope(String topic, String step) {
            return scope(topic + " " + step);
        }

        @Override
        public PushScope openPushScope(String topic) {
            return new PushScope() {
                @Override
                public Map<String, String> systemMeta() {
                    return Map.of();
                }

                @Override
                public void onError(Throwable error) {
                    HEARD.add("push to " + topic + ": " + error.getMessage());
                }

                @Override
                public void close() {
                    HEARD.add("close push to " + topic);
                }
            };
        }

        @Override
        public void onEvent(TaskEvent event) {}
    }

    @BeforeAll
    static void createEngine() throws Exception {
        ds = TestDb.create(1);
        engine = (VardeEngine) Varde.builder(ds).nodeName("n").migrateSchema(false).observer(new Observer()).build();
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @BeforeEach
    void forget() {
        HEARD.clear();
    }

    private ActiveTaskHandle<String> task(long id, Map<String, String> meta) {
        ClaimedRow row = new ClaimedRow(id, 7, NOW, "k", 1, 0, (short) 0, "text", null, Map.of(), meta, null, null, null, false);
        return new ActiveTaskHandle<>(engine, "mail", row, 7, null,
            new BatchDeadline(Duration.ofNanos(10), null, InstantSource.fixed(NOW), nanos::get));
    }

    private static TaskDraft<String> draft(String topic) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, "k", "v");
    }

    /** A slow handler would otherwise hold on to it twice, encoded and decoded. */
    @Test
    void aTaskLetsGoOfItsEncodedPayload() {
        ClaimedRow row = new ClaimedRow(1, 7, NOW, "k", 1, 0, (short) 0, "text", new byte[10], Map.of(), Map.of(), null, null, null, false);
        assertThat(new ActiveTaskHandle<>(engine, "mail", row, 7, null,
            new BatchDeadline(Duration.ofNanos(10), null, InstantSource.fixed(NOW), nanos::get)).row.payload()).isNull();
        assertThat(row.payload()).hasSize(10);
    }

    @Test
    void whatItSaysAboutItsProgressMayBeAnything() {
        ActiveTaskHandle<String> task = task(1, Map.of());
        assertThat(task.progress()).isNull();
        task.reportProgress(10, null);
        assertThat(task.progress()).extracting(TaskProgress::percent, TaskProgress::detail).containsExactly(10, null);
        task.reportProgress(20, "a\0b" + "c".repeat(ActiveTaskHandle.MAX_PROGRESS_DETAIL));
        assertThat(task.progress()).extracting(TaskProgress::percent, TaskProgress::detail)
            .containsExactly(20, "a b" + "c".repeat(ActiveTaskHandle.MAX_PROGRESS_DETAIL - 3));
    }

    @Test
    void aHeartbeatSendsTheProgressOfSomeTasks() {
        assertThat(engine.lease.progress(7)).isNull();
        try {
            for (int id = 1; id <= 1_001; id++) {
                ActiveTaskHandle<String> task = task(id, Map.of());
                task.reportProgress(10, null);
                engine.activeTasks.put((long) id, task);
            }
            assertThat(engine.lease.progress(7)).satisfies(json -> assertThat(json.split("\"p\":10", -1)).hasSize(1_001));
        } finally {
            engine.activeTasks.clear();
        }
    }

    // ---- interrupts ----

    @Test
    void aCancelRequestInterruptsAThreadThatWantsThat() {
        ActiveTaskHandle<String> early = task(1, Map.of());
        early.requestCancel();
        assertThat(early.isCancelRequested()).isTrue();
        early.attach(Thread.currentThread(), false);
        assertThat(Thread.interrupted()).as("it only wants to be told").isFalse();
        early.requestCancel();
        assertThat(Thread.interrupted()).isFalse();
        early.attach(Thread.currentThread(), true);
        assertThat(Thread.interrupted()).as("it was requested before the handler started").isTrue();
        early.requestCancel();
        assertThat(Thread.interrupted()).isTrue();
        early.detach();
        early.requestCancel();
        early.interrupt();
        assertThat(Thread.interrupted()).as("the thread runs something else by now").isFalse();

        ActiveTaskHandle<String> undisturbed = task(1, Map.of());
        undisturbed.attach(Thread.currentThread(), true);
        assertThat(Thread.interrupted()).isFalse();
        undisturbed.interrupt();
        assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void theDeadlineInterruptsAThreadOnce() {
        ActiveTaskHandle<String> task = task(1, Map.of());
        task.interruptForDeadline();
        task.attach(Thread.currentThread(), false);
        assertThat(Thread.interrupted()).isFalse();
        task.interruptForDeadline();
        assertThat(Thread.interrupted()).isTrue();
        task.interruptForDeadline();
        assertThat(Thread.interrupted()).isFalse();

        ActiveTaskHandle<String> late = task(1, Map.of());
        nanos.set(10);
        assertThat(late.deadline.pass()).isTrue();
        late.attach(Thread.currentThread(), false);
        assertThat(Thread.interrupted()).as("it passed before the handler started").isTrue();
        late.interruptForDeadline();
        assertThat(Thread.interrupted()).isFalse();
    }

    // ---- what a task knows ----

    @Test
    void readsWhatTheEngineStoredWithTheTask() {
        ActiveTaskHandle<String> plain = task(5, Map.of());
        assertThat(plain.batchSummary()).isNull();
        assertThat(plain.revivedFrom()).isNull();
        assertThat(plain.idempotencyKey()).isEqualTo("mail:5:1767225600000000");
        assertThat(plain.systemMeta()).isEmpty();
        assertThat(plain.deadline()).isEqualTo(NOW.plusNanos(10));
        assertThat(plain.extendDeadline(Duration.ofNanos(50))).isEqualTo(plain.deadline()).isEqualTo(NOW.plusNanos(50));

        ActiveTaskHandle<String> revived = task(5, Map.of("first_run", "3:17", "revived_from", "4", "batch_summary.id", "9"));
        assertThat(revived.batchSummary()).isNotNull().satisfies(summary -> assertThat(summary.batchId()).isEqualTo(9));
        assertThat(revived.revivedFrom()).isEqualTo(4);
        assertThat(revived.idempotencyKey()).isEqualTo("mail:3:17");
        assertThat(revived.systemMeta()).hasSize(3);
    }

    @Test
    void anExecutionScopeIsOpenOncePerThread() {
        ActiveTaskHandle<String> task = task(5, Map.of("trace", "t"));
        try (VardeObserver.Scope outer = task.openScope()) {
            task.openScope().close();
            outer.onError(new IllegalStateException("no"));
            try (VardeObserver.Scope step = task.openStepScope("decode")) {
                step.onError(new IllegalStateException("bad"));
            }
        }
        assertThat(HEARD).containsExactly("open task 5 {trace=t}", "task 5 {trace=t} no", "open mail decode", "mail decode bad",
            "close mail decode", "close task 5 {trace=t}");
        task.openScope().close();
        assertThat(HEARD).endsWith("open task 5 {trace=t}", "close task 5 {trace=t}").hasSize(8);
    }

    @Test
    void aCommitThatIsTriedAgainDropsWhatItsHooksPushed() {
        ActiveTaskHandle<String> task = task(5, Map.of());
        assertThat(task.needsTransaction()).isFalse();
        task.push(draft("handler"));
        assertThat(task.needsTransaction()).isTrue();
        for (int attempt = 0; attempt < 2; attempt++) {
            task.beginCommit();
            assertThat(task.staged()).extracting(staged -> staged.push().topic()).containsExactly("handler");
            task.push(draft("hook"));
            assertThat(HEARD).hasSize(2 * attempt);
        }
        task.beginCommit();
        assertThat(HEARD).containsExactly("push to hook: Staged push rolled back", "close push to hook",
            "push to hook: Staged push rolled back", "close push to hook");
        HEARD.clear();
        task.closeStaged(null);
        task.closeStaged(null);
        assertThat(HEARD).containsExactly("close push to handler");

        ActiveTaskHandle<String> hooked = task(6, Map.of());
        hooked.onCommit(_ -> {});
        assertThat(hooked.needsTransaction()).isTrue();
        assertThat(hooked.hooks()).hasSize(1);
    }

    // ---- contexts ----

    private static ClaimContextRegistration<?> context(String name, ClaimContext context) {
        return ClaimContextRegistration.<ClaimContext>builder(name, (_, _) -> context).bind(ClaimContext.class).build();
    }

    /** Or else an interrupt that was meant for the task would reach whatever the thread does next. */
    @Test
    void aThreadIsDoneWithTheTasksOnceTheirContextsAreOpen() {
        for (boolean fails : new boolean[] {false, true}) {
            ActiveTaskHandle<String> task = task(1, Map.of());
            List<Boolean> runsHere = new ArrayList<>();
            List<Decision> decisions = new ArrayList<>();
            TaskRunner<String> runner = new TaskRunner<>(engine, "mail", TopicOptions.defaults(), _ -> Decision.success(), null,
                engine.pushes.codec("mail", TestDb.STRING), List.of(ClaimContextRegistration.<ClaimContext>builder("asks", (_, _) -> {
                    runsHere.add(task.runsHere());
                    if (fails) {
                        throw new IllegalStateException("no context");
                    }
                    return new ClaimContext() {};
                }).bind(ClaimContext.class).build()));
            assertThat(runner.openContexts(new TaskContexts<>("mail", List.of(task)), List.of(task), task.deadline,
                (_, decision) -> decisions.add(decision))).isEqualTo(!fails);
            assertThat(decisions).hasSize(fails ? 1 : 0);
            runsHere.add(task.runsHere());
            assertThat(runsHere).containsExactly(true, false);
        }
    }

    private static ClaimContext deciding(@Nullable Map<Long, Decision> decisions) {
        return new ClaimContext() {
            @Override
            @SuppressWarnings("NullAway") // what a careless context may return
            public Map<Long, Decision> apply(List<? extends Task<?>> tasks, Map<Long, Decision> before) {
                HEARD.add("decided " + before);
                return decisions;
            }

            @Override
            public void close() {
                HEARD.add("close " + decisions);
            }
        };
    }

    @Test
    void theMoreSevereDecisionWins() throws Exception {
        ActiveTaskHandle<String> one = task(1, Map.of());
        ActiveTaskHandle<String> two = task(2, Map.of());
        one.decision = Decision.success();
        two.decision = new Decision.Filtered("two");
        TaskContexts<String> contexts = new TaskContexts<>("mail", List.of(one, two));
        contexts.apply(d -> d);
        assertThat(HEARD).as("not open yet").isEmpty();
        contexts.open(List.of(context("none", deciding(null)),
            context("first", deciding(Map.of(1L, new Decision.Filtered("one"), 2L, Decision.success()))), context("second", deciding(Map.of()))));
        assertThat(one.findContext(ClaimContext.class)).isPresent();
        contexts.apply(d -> d);
        assertThat(one.decision).isEqualTo(new Decision.Filtered("one"));
        assertThat(two.decision).isEqualTo(new Decision.Filtered("two"));
        assertThat(HEARD).as("each sees what the ones before it decided").hasSize(3);
        assertThat(HEARD.get(1)).contains("1=Success");
        assertThat(HEARD.get(2)).contains("1=Filtered");
        HEARD.clear();
        contexts.close();
        assertThat(HEARD).as("the last one closes first").hasSize(3).startsWith("close {}").endsWith("close null");
        assertThat(contexts.commitHooks(List.of())).isEmpty();
    }

    @Test
    void aContextDecidesOnlyAboutItsOwnTasks() throws Exception {
        ActiveTaskHandle<String> one = task(1, Map.of());
        one.decision = Decision.success();
        TaskContexts<String> contexts = new TaskContexts<>("mail", List.of(one));
        contexts.open(List.of(context("wrong", deciding(Map.of(2L, Decision.success())))));
        assertThatThrownBy(() -> contexts.apply(d -> d)).isInstanceOf(IllegalStateException.class)
            .hasMessage("ClaimContext.apply returned decision for unknown task id 2");
    }

    @Test
    void aContextHasACommitHookOrNone() throws Exception {
        CommitHook hook = _ -> {};
        ActiveTaskHandle<String> one = task(1, Map.of());
        TaskContexts<String> contexts = new TaskContexts<>("mail", List.of(one));
        ClaimContext hooked = new ClaimContext() {
            @Override
            public @Nullable CommitHook onCommit(List<? extends Task<?>> succeeded) {
                HEARD.add("asked about " + succeeded.size());
                return hook;
            }

            @Override
            public void afterCommit(List<? extends Task<?>> succeeded) {
                HEARD.add("committed " + succeeded.size());
            }
        };
        contexts.open(List.of(context("none", new ClaimContext() {}), context("hooked", hooked)));
        assertThat(contexts.commitHooks(List.of(one))).containsExactly(hook);
        contexts.afterCommit(List.of(one));
        contexts.afterCommit(List.of());
        assertThat(contexts.commitHooks(List.of())).isEmpty();
        assertThat(HEARD).containsExactly("asked about 1", "committed 1");
    }

    @Test
    void aThreadThatComesTooLateIsInterruptedAtOnce() {
        ActiveTaskHandle<String> task = task(1, Map.of());
        task.interrupt();
        task.attach(Thread.currentThread(), false);
        assertThat(Thread.interrupted()).isTrue();
    }

    /** The slots' own threads are interrupted together, when their executor is shut down. */
    @Test
    void aForcedShutdownInterruptsAThreadOfItsOwnOnce() {
        ActiveTaskHandle<String> early = task(1, Map.of());
        early.attach(Thread.currentThread(), false, true);
        early.interruptForForcedStop();
        assertThat(Thread.interrupted()).isTrue();
        early.interruptForForcedStop();
        assertThat(Thread.interrupted()).isFalse();

        engine.lifecycle.forcedStop = true;
        try {
            early.attach(Thread.currentThread(), false, true);
            assertThat(Thread.interrupted()).as("once is enough").isFalse();
            ActiveTaskHandle<String> late = task(2, Map.of());
            late.attach(Thread.currentThread(), false);
            assertThat(Thread.interrupted()).as("the executor does it").isFalse();
            late.attach(Thread.currentThread(), false, true);
            assertThat(Thread.interrupted()).isTrue();
            late.interruptForForcedStop();
            assertThat(Thread.interrupted()).isFalse();
        } finally {
            engine.lifecycle.forcedStop = false;
        }
    }

    @Test
    void knowsWhetherItRunsOnThisThread() throws Exception {
        ActiveTaskHandle<String> task = task(1, Map.of());
        assertThat(task.runsHere()).isFalse();
        task.attach(Thread.currentThread(), false);
        assertThat(task.runsHere()).isTrue();
        task.attach(Thread.ofVirtual().unstarted(() -> { }), false);
        assertThat(task.runsHere()).isFalse();
    }

    @Test
    void knowsWhatItWasScheduledFor() {
        assertThat(task(1, Map.of()).scheduledFor()).isNull();
        assertThat(task(1, Map.of(EncodedPusher.SCHEDULED_FOR, NOW.toString())).scheduledFor()).isEqualTo(NOW);
    }
}
