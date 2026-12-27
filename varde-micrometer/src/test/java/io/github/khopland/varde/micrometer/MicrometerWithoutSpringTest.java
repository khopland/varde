package io.github.khopland.varde.micrometer;


import io.github.khopland.varde.TopicRef;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.junit.VardeExtension;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** The module on a plain {@code Varde.builder()}, with no Spring anywhere on the classpath. */
class MicrometerWithoutSpringTest {

    private static final String TOPIC = "mm-mail";

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CountDownLatch release = new CountDownLatch(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .observer(new MicrometerVardeObserver(registry))
        .handler(new MailHandler(release)));

    static final TopicRef<String> MAIL_HANDLER_TOPIC = TopicRef.of(TOPIC, String.class);
    static final class MailHandler implements TopicHandler<String> {
        @Override public TopicRef<String> topic() { return MAIL_HANDLER_TOPIC; }
        private final CountDownLatch release;

        MailHandler(CountDownLatch release) {
            this.release = release;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(1).batchSize(1);
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            if (task.identifier().equals("held")) {
                release.await(10, TimeUnit.SECONDS);
            }
            return Decision.success();
        }
    }

    @Test
    void recordsTaskMetricsAndQueueGauges() {
        assertThat(getClass().getClassLoader().getResource("org/springframework/context/ApplicationContext.class")).isNull();

        ext.varde().push(TaskDraft.of(MAIL_HANDLER_TOPIC, "m1", "x"));
        ext.tester().drain(MAIL_HANDLER_TOPIC);

        assertThat(registry.get("varde.tasks.pushed").tag("topic", TOPIC).counter().count()).isEqualTo(1.0);
        assertThat(registry.get("varde.tasks.handled").tag("topic", TOPIC).tag("outcome", "succeeded").counter().count())
            .isEqualTo(1.0);
        assertThat(registry.get("varde.task.duration").tag("topic", TOPIC).timer().count()).isEqualTo(1);

        VardeQueueMetrics gauges = new VardeQueueMetrics(ext.varde(), Duration.ofSeconds(10));
        gauges.bindTo(registry);
        ext.varde().push(TaskDraft.of(MAIL_HANDLER_TOPIC, "held", "x"));
        ext.varde().push(TaskDraft.of(MAIL_HANDLER_TOPIC, "waiting", "x"));
        try {
            gauges.refreshNow();
            assertThat(registry.get(VardeQueueMetrics.TOPICS).gauge().value()).isGreaterThanOrEqualTo(1.0);
            double queued = registry.find(VardeQueueMetrics.TASKS).tag("topic", TOPIC).gauges().stream()
                .mapToDouble(g -> g.value())
                .sum();
            assertThat(queued).isEqualTo(2.0);
        } finally {
            release.countDown();
        }
        ext.tester().drain(MAIL_HANDLER_TOPIC);
    }
}
