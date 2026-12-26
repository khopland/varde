package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Zero-boilerplate {@link VardeTask} with {@code name}, inline options, {@link VardeName}, and {@link TopicRef}. */
@SpringBootTest(
    classes = VardeDirectTaskAnnotationTest.App.class,
    properties = {
        "varde.defaults.batch-size=12",
        "varde.topics.direct-welcome.concurrency=7",
        "test.direct.topic=direct-placeholder"
    }
)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeDirectTaskAnnotationTest {

    record Signup(String email) {}

    record WrongPayload(int code) {}

    static final TopicRef<Signup> WELCOME = TopicRef.of("direct-welcome", Signup.class);
    static final TopicRef<Signup> TASK_ONLY = TopicRef.of("direct-task-only", Signup.class);
    static final TopicRef<Void> PING = TopicRef.keyOnly("direct-ping");
    static final TopicRef<String> PLACEHOLDER = TopicRef.of("direct-placeholder", String.class);

    static class Recorder {
        final List<String> events = new CopyOnWriteArrayList<>();
    }

    static class Handlers {
        private final Recorder recorder;

        Handlers(Recorder recorder) {
            this.recorder = recorder;
        }

        @VardeTask(
            name = "direct-welcome",
            ordering = Ordering.SINGULAR,
            concurrency = 4,
            maxAttempts = 3,
            replaceable = true,
            executionTimeout = "90s"
        )
        public void sendWelcome(Signup signup) {
            recorder.events.add("welcome:" + signup.email());
        }

        @VardeTask(name = "direct-task-only", maxAttempts = 2)
        public Decision handleTaskOnly(Task<Signup> task) {
            recorder.events.add("task:" + task.identifier() + ":" + task.payload().email());
            return Decision.success("ok");
        }

        @VardeTask
        @VardeName("direct-ping")
        public void ping() {
            recorder.events.add("ping");
        }

        @VardeTask(name = "${test.direct.topic}")
        public void placeholder(String value) {
            recorder.events.add("placeholder:" + value);
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired Recorder recorder;

    @Test
    void pushesAndRunsDirectNamedTasksViaTopicRef() {
        varde.push(WELCOME, "u-1", new Signup("a@example.com"));
        varde.replace(WELCOME, "u-1", new Signup("b@example.com"));
        varde.push(TASK_ONLY, "t-1", new Signup("c@example.com"));
        varde.push(PING, "p-1");
        varde.push(PLACEHOLDER, "ph-1", "hello");

        tester.drain(WELCOME.name());
        tester.drain(TASK_ONLY.name());
        tester.drain(PING.name());
        tester.drain(PLACEHOLDER.name());

        VardeAssertions.assertThat(tester).task(WELCOME.name(), "u-1").succeeded();
        VardeAssertions.assertThat(tester).task(TASK_ONLY.name(), "t-1").succeededWithDetail("ok");
        VardeAssertions.assertThat(tester).task(PING.name(), "p-1").succeeded();
        VardeAssertions.assertThat(tester).task(PLACEHOLDER.name(), "ph-1").succeeded();

        assertThat(recorder.events).containsExactlyInAnyOrder(
            "welcome:b@example.com",
            "task:t-1:c@example.com",
            "ping",
            "placeholder:hello"
        );
    }

    @Test
    void appliesDefaultsThenInlineOptionsThenYamlOverrides() {
        VardeEngine engine = (VardeEngine) varde;
        TopicOptions options = engine.registeredTopicOptions("direct-welcome");
        assertThat(options).isNotNull();
        // From varde.defaults.batch-size=12
        assertThat(options.batchSize()).isEqualTo(12);
        // From @VardeTask inline options
        assertThat(options.ordering()).isEqualTo(Ordering.SINGULAR);
        assertThat(options.retryPolicy().maxAttempts()).isEqualTo(3);
        assertThat(options.replaceable()).isTrue();
        assertThat(options.executionTimeout()).isEqualTo(Duration.ofSeconds(90));
        // Overridden by varde.topics.direct-welcome.concurrency=7 (wins over inline concurrency=4)
        assertThat(options.concurrency()).isEqualTo(7);
    }

    @Test
    void rejectsPayloadTypeMismatchOnLocallyRegisteredTopic() {
        TopicRef<WrongPayload> wrong = TopicRef.of("direct-welcome", WrongPayload.class);
        assertThatThrownBy(() -> varde.push(wrong, "u-wrong", new WrongPayload(42)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Payload type mismatch")
            .hasMessageContaining("direct-welcome");
    }

    @Test
    void handlerHintsDiscoverPayloadsOfDirectNamedTaskMethods() {
        RuntimeHints hints = new RuntimeHints();
        HandlerHints.register(hints, HandlerHints.taskMethodPayloads(Handlers.class));
        assertThat(RuntimeHintsPredicates.reflection().onType(Signup.class)).accepts(hints);
    }

    @Test
    void rejectsInvalidDirectVardeTaskAnnotations() {
        VardeMethodHandlers processor = new VardeMethodHandlers();

        assertThatThrownBy(() -> processor.postProcessAfterInitialization(new MissingName(), "missing"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("without a topic name or TopicSpec");

        assertThatThrownBy(() -> processor.postProcessAfterInitialization(new BothSpecAndName(), "both"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("both a TopicSpec and a topic name");

        assertThatThrownBy(() -> processor.postProcessAfterInitialization(new MultipleOrderings(), "multi"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("more than one value");

        assertThatThrownBy(() -> processor.postProcessAfterInitialization(new InvalidOptionCombo(), "combo"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("invalid @VardeTask option combination");

        assertThatThrownBy(() -> processor.postProcessAfterInitialization(new BadTimeout(), "timeout"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("executionTimeout");
    }

    interface DummySpec extends io.github.khopland.varde.TopicSpec<String> {}

    static class MissingName {
        @VardeTask
        void handle(String s) {}
    }

    static class BothSpecAndName {
        @VardeTask(value = DummySpec.class, name = "conflict")
        void handle(String s) {}
    }

    static class MultipleOrderings {
        @VardeTask(name = "multi-ord", ordering = {Ordering.FIFO, Ordering.SINGULAR})
        void handle(String s) {}
    }

    static class InvalidOptionCombo {
        @VardeTask(name = "bad-combo", ordering = Ordering.FIFO, laneBlocking = LaneBlocking.ON_DEAD_LETTER)
        void handle(String s) {}
    }

    static class BadTimeout {
        @VardeTask(name = "bad-timeout", executionTimeout = "not-a-duration")
        void handle(String s) {}
    }

    @SpringBootApplication
    static class App {
        @Bean
        Recorder recorder() {
            return new Recorder();
        }

        @Bean
        Handlers handlers(Recorder recorder) {
            return new Handlers(recorder);
        }
    }
}
