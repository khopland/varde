package io.github.khopland.varde.junit;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TopicScope;

import org.assertj.core.api.ThrowingConsumer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link TestTask#run} and {@link TestTask#runCommitHooks} {@link TopicScope} binding. */
class TestTaskTest {

    static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);
    static final TopicRef<String> SHIPMENTS = TopicRef.of("shipments", String.class);

    private static Connection dummyConnection() {
        return (Connection) Proxy.newProxyInstance(
            TestTaskTest.class.getClassLoader(),
            new Class<?>[] { Connection.class },
            (_, _, _) -> null);
    }

    @Test
    void runTaskHandlerBindsTopicScopeAndStagesDecisionNext() throws Exception {
        TestTask<String> task = TestTask.of(ORDERS, "order-1", "payload-1");
        assertThat(TopicScope.isBound()).isFalse();

        Decision decision = task.run(t -> {
            assertThat(TopicScope.isBound()).isTrue();
            assertThat(TopicScope.current()).isSameAs(task);
            assertThat(TopicScope.requireCurrent()).isSameAs(task);
            return Decision.next(SHIPMENTS, "ship-" + t.payload());
        });

        assertThat(TopicScope.isBound()).isFalse();
        assertThat(decision).isSuccess();
        assertThat(task.stagedPushes(SHIPMENTS))
            .singleElement()
            .satisfies(draft -> {
                assertThat(draft.identifier()).isEqualTo("order-1");
                assertThat(draft.payload()).isEqualTo("ship-payload-1");
            });
    }

    @Test
    void runTopicHandlerBindsTopicScopeAndStagesDecisionNext() throws Exception {
        TopicHandler<String> handler = new TopicHandler<>() {
            @Override
            public TopicRef<String> topic() {
                return ORDERS;
            }

            @Override
            public Decision handle(Task<String> task) {
                assertThat(TopicScope.isBound()).isTrue();
                assertThat(TopicScope.requireCurrent()).isSameAs(task);
                return Decision.next(SHIPMENTS, "ship-42", "packed:" + task.payload());
            }
        };

        TestTask<String> task = TestTask.of(ORDERS, "order-42", "item");
        Decision decision = task.run(handler);

        assertThat(TopicScope.isBound()).isFalse();
        assertThat(decision).isSuccess();
        assertThat(task).stagedPush(SHIPMENTS, "ship-42", "packed:item");
    }

    @Test
    void runUnbindsTopicScopeWhenHandlerThrows() {
        TestTask<String> task = TestTask.of(ORDERS, "order-err", "boom");

        assertThatThrownBy(() -> task.run((TaskHandler<String>) _ -> {
            assertThat(TopicScope.isBound()).isTrue();
            throw new IOException("checked boom");
        }))
            .isInstanceOf(IOException.class)
            .hasMessage("checked boom");
        assertThat(TopicScope.isBound()).isFalse();

        TopicHandler<String> failingTopicHandler = TopicHandler.of(ORDERS, _ -> {
            assertThat(TopicScope.isBound()).isTrue();
            throw new IllegalStateException("runtime boom");
        });
        assertThatThrownBy(() -> task.run(failingTopicHandler))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("runtime boom");
        assertThat(TopicScope.isBound()).isFalse();
    }

    @Test
    void runRejectsNullHandlers() {
        TestTask<String> task = TestTask.of(ORDERS, "order-null", "x");
        assertThatNullPointerException().isThrownBy(() -> task.run((TaskHandler<String>) null));
        assertThatNullPointerException().isThrownBy(() -> task.run((TopicHandler<String>) null));
    }

    @Test
    void runCommitHooksBindsTopicScopeAndInvokesCompletionsOnSuccess() throws Exception {
        TestTask<String> task = TestTask.of(ORDERS, "order-hook", "ok");
        List<String> events = new ArrayList<>();
        AtomicBoolean scopeBoundInCompletion = new AtomicBoolean(true);

        task.onCommit(_ -> {
            assertThat(TopicScope.isBound()).isTrue();
            assertThat(TopicScope.current()).isSameAs(task);
            assertThat(TopicScope.requireCurrent()).isSameAs(task);
            events.add("hook-1");
            assertThat(TopicScope.afterCompletion(committed -> {
                scopeBoundInCompletion.set(TopicScope.isBound());
                events.add("completion-1:" + committed);
            })).isTrue();
        });
        task.onCommit(_ -> {
            events.add("hook-2");
            Decision.next(SHIPMENTS, "from-hook");
            assertThat(TopicScope.afterCompletion(committed -> events.add("completion-2:" + committed))).isTrue();
        });

        task.runCommitHooks(dummyConnection());

        assertThat(TopicScope.isBound()).isFalse();
        assertThat(scopeBoundInCompletion).isFalse();
        assertThat(events).containsExactly("hook-1", "hook-2", "completion-1:true", "completion-2:true");
        assertThat(task).stagedPush(SHIPMENTS, "order-hook", "from-hook");
    }

    @Test
    void runCommitHooksInvokesCompletionsWithFalseWhenHookThrows() {
        TestTask<String> task = TestTask.of(ORDERS, "order-fail-hook", "bad");
        List<Boolean> results = new ArrayList<>();

        task.onCommit(_ -> {
            assertThat(TopicScope.afterCompletion(results::add)).isTrue();
        });
        task.onCommit(_ -> {
            assertThat(TopicScope.afterCompletion(results::add)).isTrue();
            throw new SQLException("db constraint failed");
        });

        assertThatThrownBy(() -> task.runCommitHooks(dummyConnection()))
            .isInstanceOf(SQLException.class)
            .hasMessage("db constraint failed");

        assertThat(TopicScope.isBound()).isFalse();
        assertThat(results).containsExactly(false, false);
    }

    /** The transaction that runs a hook has the task locked, so the engine refuses all of these there. */
    @Test
    void aCommitHookHasTheHeadersFromWhereItWasRegistered() throws Exception {
        TestTask<String> task = TestTask.of("a", "x");
        List<Map<String, String>> seen = new ArrayList<>();
        TopicScope.runWithHeader(HeaderKey.TENANT_ID, "acme", () -> task.onCommit(_ -> seen.add(TopicScope.headers())));
        task.onCommit(_ -> seen.add(TopicScope.headers()));

        TopicScope.runWithHeader(HeaderKey.TENANT_ID, "other", () -> task.runCommitHooks(dummyConnection()));
        assertThat(seen).containsExactly(Map.of(HeaderKey.TENANT_ID.name(), "acme"), Map.of());
    }

    @Test
    void nothingIsSavedInACommitHook() throws Exception {
        for (ThrowingConsumer<TestTask<String>> save : List.<ThrowingConsumer<TestTask<String>>>of(
                task -> task.saveCursor("c"), task -> task.once("step", String.class, () -> "x"), TestTask::complete,
                task -> task.onCommit(_ -> {}))) {
            TestTask<String> task = TestTask.of("a", "x");
            task.onCommit(_ -> save.accept(task));
            assertThatThrownBy(() -> task.runCommitHooks(dummyConnection())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("while a commit hook runs");
            save.accept(TestTask.of("a", "x"));
        }
    }

    /** Without this, a hook that is added too late would never run, and nobody would know. */
    @Test
    void aThreadThatAHookStartedAddsNoHookEither() throws Exception {
        TestTask<String> task = TestTask.of("a", "x");
        AtomicReference<@Nullable Throwable> refused = new AtomicReference<>();
        task.onCommit(_ -> {
            Thread other = Thread.ofVirtual().start(() -> refused.set(catchThrowable(() -> task.onCommit(_ -> {}))));
            try {
                other.join();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });
        task.runCommitHooks(dummyConnection());
        assertThat(refused.get()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusesStepsAndCursorsThatTheEngineCannotKeep() throws Exception {
        TestTask<String> task = TestTask.of("a", "x");
        for (String step : List.of("", " ", "a\0b")) {
            assertThatThrownBy(() -> task.once(step, String.class, () -> "y")).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> task.saveCursor("a\0b")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> task.once("outer", String.class, () -> task.once("outer", String.class, () -> "y")))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("'outer' runs already");
        assertThat(task.once("outer", String.class, () -> "again")).as("The step failed, so it may run again").isEqualTo("again");
        assertThatThrownBy(() -> task.once("last", String.class, () -> {
            task.complete();
            return "y";
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("complete");
        assertThat(task.onceResults()).containsOnlyKeys("outer");
    }

    @Test
    void aSignalOfAnotherTopicIsRefused() {
        SignalRef<String> approved = SignalRef.of(TopicRef.of("orders", String.class), "approved", String.class);
        assertThat(TestTask.of(TopicRef.of("orders", String.class), "a", "x").withSignal(approved, "yes").signal(approved))
            .isEqualTo(new Signal.Received<>("yes"));
        assertThatThrownBy(() -> TestTask.of(TopicRef.of("invoices", String.class), "a", "x").signal(approved))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContainingAll("approved", "orders", "invoices");
        assertThat(TestTask.of("a", "x").signal(approved)).as("Made without a topic").isInstanceOf(Signal.NotYet.class);
    }
}
