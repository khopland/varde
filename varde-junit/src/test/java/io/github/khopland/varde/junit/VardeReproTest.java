package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.ReproBundle;
import io.github.khopland.varde.ReproOptions;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.json.JsonMapper;

class VardeReproTest {

    record OrderPayload(String orderId, String email, int amount) {}

    interface OrdersTopic extends TopicSpec<OrderPayload> {}

    private final PayloadCodecs codecs = new JacksonPayloadCodecs(JsonMapper.builder().build());
    private final AtomicBoolean shouldFail = new AtomicBoolean(true);
    private final AtomicReference<Instant> observedDeadline = new AtomicReference<>();

    private final TaskHandler<OrderPayload> handler = task -> {
        observedDeadline.set(task.extendDeadline(Duration.ofMinutes(5)));
        if (shouldFail.get()) {
            return Decision.deadLetter(new IllegalStateException("payment gateway rejected order " + task.payload().orderId()));
        }
        return Decision.success("processed:" + task.payload().orderId());
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .configure(b -> b.codecs(codecs).handler(TopicHandler.forTopic(OrdersTopic.class, handler)));

    @Test
    void exportAndReplayDeadLetterZeroDbAndWithPostgres() {
        VardeTester tester = ext.tester();
        tester.setManualProcessing(true);
        Instant prodTime = Instant.parse("2026-06-15T12:30:00Z");
        tester.setClock(prodTime);

        var pushed = ext.varde().push(TaskDraft.of(OrdersTopic.class, "order-42",
                new OrderPayload("order-42", "alice@example.com", 99))
            .toBuilder()
            .header("Authorization", "Bearer top-secret")
            .header("X-Tenant", "acme")
            .build());
        tester.drain(OrdersTopic.class);

        // Export redacted repro bundle from Postgres
        ReproBundle bundle = ext.varde().admin().exportRepro(pushed.taskId()).orElseThrow();
        String json = bundle.toJson();
        ReproBundle reloaded = ReproBundle.fromJson(json);

        assertThat(reloaded.kind()).isEqualTo(ReproBundle.Kind.TASK);
        assertThat(reloaded.redaction().profile()).isEqualTo("default");
        assertThat(reloaded.redaction().redactedPaths())
            .contains("$.task.headers.Authorization", "$.task.payload.email");
        assertThat(reloaded.task().headers())
            .containsEntry("Authorization", "[REDACTED]")
            .containsEntry("X-Tenant", "acme");
        assertThat(reloaded.task().attemptErrors()).hasSize(1);

        // 1) Zero-DB direct replay on JUnit thread (breakpoint-friendly)
        shouldFail.set(false);
        var zeroDb = VardeRepro.replay(reloaded)
            .codecs(codecs)
            .handle(OrderPayload.class, handler);

        assertThat(zeroDb.threw()).isFalse();
        assertThat(zeroDb.decision()).isEqualTo(Decision.success("processed:order-42"));
        assertThat(zeroDb.task().payload().email()).isEqualTo("[REDACTED]");
        assertThat(zeroDb.task().payload().amount()).isEqualTo(99);
        assertThat(zeroDb.task().headers()).containsEntry("X-Tenant", "acme");
        assertThat(observedDeadline.get()).isEqualTo(reloaded.dbClock().plus(Duration.ofMinutes(5)));

        // 2) Full Postgres replay via VardeTester
        tester.advanceClock(Duration.ofDays(10));
        VardeAdmin.TaskSummary summary = VardeRepro.replay(reloaded).on(tester);
        assertThat(summary.state()).isEqualTo("succeeded");
        assertThat(summary.identifier()).isEqualTo("order-42");

        // Unredacted export preserves original email & header
        ReproBundle unredacted = ext.varde().admin()
            .exportRepro(pushed.taskId(), ReproOptions.unredacted()).orElseThrow();
        TestTask<OrderPayload> rawTask = VardeRepro.replay(unredacted).codecs(codecs).toTestTask(OrderPayload.class);
        assertThat(rawTask.payload().email()).isEqualTo("alice@example.com");
        assertThat(rawTask.headers()).containsEntry("Authorization", "Bearer top-secret");
    }
}
