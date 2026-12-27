package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Steps of a task that do not run again once they have a result. */
class OnceTest {

    @VardeName("once-orders")
    interface OrderTopic extends TopicSpec<String> {}

    @FunctionalInterface
    private interface Body {
        Decision handle(Task<String> task) throws Exception;
    }

    private record OrderHandler(AtomicReference<Body> body) implements OrderTopic, TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofSeconds(1)).attempts(3).withJitter(0.0));
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return body.get().handle(task);
        }
    }

    private static final PayloadCodecs JSON = new JacksonPayloadCodecs(JsonMapper.builder().build());

    private final AtomicReference<Body> body = new AtomicReference<>();
    /** The steps that ran, in order. */
    private final List<String> ran = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b.handler(new OrderHandler(body))
        .codecs(type -> type.equals(TypeRef.of(Integer.class)) ? JSON.codecFor(type) : null));

    private @Nullable String step(Task<String> task, String step, @Nullable String result) {
        return task.<@Nullable String, RuntimeException>once(step, String.class, () -> {
            ran.add(step);
            return result;
        });
    }

    private long push() {
        return ext.varde().push(OrderTopic.class, "order", "bad").taskId();
    }

    private void drain() {
        ext.tester().drain(OrderTopic.class);
    }

    @Test
    void aRetryGetsTheResultsOfTheStepsThatRan() {
        List<String> seen = new CopyOnWriteArrayList<>();
        body.set(task -> {
            seen.add(step(task, "charge", "pay-1") + "/" + step(task, "nothing", null));
            task.once("mail", () -> ran.add("mail"));
            if (task.failures() == 0) {
                throw new IllegalStateException("after the steps");
            }
            seen.add(String.valueOf(step(task, "label", "l-1")));
            return Decision.success();
        });
        push();
        drain();
        ext.tester().advanceClock(Duration.ofSeconds(2));
        drain();
        VardeAssertions.assertThat(ext).task(OrderTopic.class, "order").succeeded();
        assertThat(ran).containsExactly("charge", "nothing", "mail", "label");
        assertThat(seen).containsExactly("pay-1/null", "pay-1/null", "l-1");
    }

    @Test
    void aStepThatThrowsRunsAgain() {
        body.set(task -> {
            task.once("charge", () -> {
                ran.add("charge");
                if (task.failures() == 0) {
                    throw new java.io.IOException("no answer");
                }
            });
            return Decision.success();
        });
        push();
        drain();
        ext.tester().advanceClock(Duration.ofSeconds(2));
        drain();
        VardeAssertions.assertThat(ext).task(OrderTopic.class, "order").succeeded();
        assertThat(ran).containsExactly("charge", "charge");
    }

    @Test
    void aReviveKeepsTheResultsUnlessThePayloadChangesAndAReplayStartsOver() {
        body.set(task -> {
            step(task, "charge", "pay-1");
            return "ok".equals(task.payload()) ? Decision.success() : Decision.deadLetter(new IllegalStateException("bad"));
        });
        VardeAdmin admin = ext.varde().admin();
        long first = push();
        drain();
        admin.tasks(first).revive();
        drain();
        assertThat(ran).containsExactly("charge");

        long second = ext.tester().task(OrderTopic.class, "order").taskId();
        long done = admin.reviveWithPayload(OrderTopic.class, second, "ok").orElseThrow();
        drain();
        assertThat(ran).containsExactly("charge", "charge");

        admin.replay(done);
        drain();
        assertThat(ran).containsExactly("charge", "charge", "charge");
    }

    @Test
    void severalThreadsCanRunStepsAtTheSameTime() {
        body.set(task -> {
            TopicScope.Context context = TopicScope.capture();
            try (ExecutorService threads = Executors.newThreadPerTaskExecutor(context.threadFactory(Thread.ofVirtual().factory()))) {
                List<Future<@Nullable String>> steps = IntStream.range(0, 8)
                    .mapToObj(i -> threads.<@Nullable String>submit(() -> step(task, "step-" + i, "r-" + i))).toList();
                for (int i = 0; i < steps.size(); i++) {
                    assertThat(steps.get(i).get()).isEqualTo("r-" + i);
                }
            }
            return task.failures() == 0 ? Decision.retry(new IllegalStateException("again")) : Decision.success();
        });
        push();
        drain();
        ext.tester().advanceClock(Duration.ofSeconds(2));
        drain();
        VardeAssertions.assertThat(ext).task(OrderTopic.class, "order").succeeded();
        assertThat(ran).hasSize(8).doesNotHaveDuplicates();
    }

    @Test
    void whatCannotWorkIsRefused() {
        AtomicReference<Task<String>> kept = new AtomicReference<>();
        List<Throwable> inHook = new CopyOnWriteArrayList<>();
        body.set(task -> {
            kept.set(task);
            assertThatThrownBy(() -> step(task, " ", "x")).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> task.once("outer", () -> step(task, "outer", "x")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("runs already");
            assertThatThrownBy(() -> step(task, "large", "x".repeat(64 * 1024)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("has run, but its result can't be saved");
            for (int i = 0; i < 32; i++) {
                step(task, "step-" + i, "x");
            }
            assertThatThrownBy(() -> step(task, "one-more", "x"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("follow-up tasks");
            task.onCommit(_ -> {
                try {
                    step(task, "in-hook", "x");
                } catch (IllegalStateException e) {
                    inHook.add(e);
                }
            });
            return Decision.success();
        });
        push();
        drain();
        VardeAssertions.assertThat(ext).task(OrderTopic.class, "order").succeeded();
        assertThat(inHook).singleElement().asString().contains("inside a task.onCommit hook");
        assertThatThrownBy(() -> step(kept.get(), "late", "x"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("after the attempt has ended");
        assertThat(ran).doesNotContain("one-more", "in-hook", "late");
    }

    @Test
    void aStepWhoseResultChangedItsTypeSaysWhatToDo() {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        body.set(task -> {
            step(task, "charge", "not a number");
            try {
                task.once("charge", Integer.class, () -> 1);
            } catch (VardeException e) {
                thrown.add(e);
            }
            return Decision.success();
        });
        push();
        drain();
        assertThat(thrown).singleElement().satisfies(e -> assertThat(e).hasMessageMatching("(?s).*another name.*"));
    }

    @Test
    void anAttemptThatLostItsTaskSavesNothing() throws Exception {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        body.set(task -> {
            if (task.failures() == 0 && thrown.isEmpty()) {
                try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
                    // as after a failover, when another node claims the task
                    st.executeUpdate("UPDATE varde.run_queue SET claims = claims + 1");
                }
                try {
                    step(task, "charge", "pay-1");
                } catch (VardeException e) {
                    thrown.add(e);
                    try (var conn = ext.dataSource().getConnection(); var st = conn.createStatement()) {
                        st.executeUpdate("UPDATE varde.run_queue SET claims = claims - 1");
                    }
                }
            }
            step(task, "charge", "pay-2");
            return Decision.success();
        });
        push();
        drain();
        assertThat(thrown).singleElement().satisfies(e -> assertThat(e).hasMessageContaining("Claim fenced"));
        assertThat(ran).containsExactly("charge", "charge");
    }

    @Test
    void theResultsAreNotInAnExportedRepro() {
        body.set(task -> {
            step(task, "charge", "secret");
            return Decision.deadLetter(new IllegalStateException("bad"));
        });
        long id = push();
        drain();
        String bundle = ext.varde().admin().exportRepro(id, ReproOptions.defaults()).orElseThrow().toJson();
        assertThat(bundle).doesNotContain("\"once\"", java.util.Base64.getEncoder().encodeToString("secret".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    @Test
    void aTestTaskRemembersSteps() {
        TestTask<String> task = TestTask.of("order", "x").withOnce("charge", "pay-1");
        assertThat(step(task, "charge", "other")).isEqualTo("pay-1");
        assertThat(step(task, "label", "l-1")).isEqualTo("l-1");
        assertThat(step(task, "label", "l-2")).isEqualTo("l-1");
        task.once("mail", () -> ran.add("mail"));
        assertThat(ran).containsExactly("label", "mail");
        assertThat(task.onceResults()).containsOnlyKeys("charge", "label", "mail");
    }
}
