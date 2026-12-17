package io.github.khopland.varde.junit;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchSender;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.Stage;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link PipelineHandler} topics on the engine: commit, staged pushes, batch contexts and startup checks. */
class PipelineEngineTest {

    record Named(String payload, String name) {}

    private final List<List<String>> sent = new CopyOnWriteArrayList<>();
    private final List<String> committed = new CopyOnWriteArrayList<>();
    private final AtomicInteger lookups = new AtomicInteger();
    private final AtomicInteger failSends = new AtomicInteger();

    private final class AuditSender extends BatchSender<String> {
        @Override
        protected void send(List<String> messages) {
            if (failSends.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new IllegalStateException("audit down");
            }
            sent.add(List.copyOf(messages));
        }
    }

    static class FollowUpHandler implements TopicHandler<String> {
        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    final class OrdersHandler implements PipelineHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.batchSize(10).pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Pipeline<String> pipeline(Stage<String, String> start) {
            return start
                .check((_, p) -> p.isBlank() ? Decision.filtered("blank") : Decision.success())
                .fetchAll(p -> p, keys -> {
                    lookups.incrementAndGet();
                    Map<String, String> out = new HashMap<>();
                    keys.stream().filter(k -> !k.equals("unknown")).forEach(k -> out.put(k, "name-" + k));
                    return out;
                }, Named::new, Decision.filtered("unknown name"))
                .sendAtEnd(AuditSender.class, (task, x) -> task.identifier() + ":" + x.name())
                .finish((task, x) -> {
                    task.onCommit(_ -> committed.add(x.name()));
                    ext.varde().push(FollowUpHandler.class, "after-" + task.identifier(), x.name());
                    return Decision.success();
                });
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .batchContext(BatchContextRegistration.of(AuditSender.class, (_, _) -> new AuditSender()))
        .handler(new OrdersHandler())
        .handler(new FollowUpHandler()));

    private void push(String... payloads) {
        ext.varde().pushAll(Arrays.stream(payloads)
            .map(p -> TaskDraft.of(OrdersHandler.class, "k-" + p.strip(), p)).toList());
    }

    @Test
    void oneLookupAndOneSendPerBatchAndEverythingElseCommitsWithTheTask() {
        push("a", "b", " ", "unknown");

        ext.tester().drainOnly(OrdersHandler.class);

        assertThat(lookups).hasValue(1);
        assertThat(sent).hasSize(1);
        assertThat(sent.getFirst()).containsExactlyInAnyOrder("k-a:name-a", "k-b:name-b");
        assertThat(committed).containsExactlyInAnyOrder("name-a", "name-b");
        assertThat(ext.tester().task(FollowUpHandler.class, "after-k-a").parentId())
            .isEqualTo(ext.tester().task(OrdersHandler.class, "k-a").taskId());
        ext.tester().assertFiltered(OrdersHandler.class, "k-", "blank");
        ext.tester().assertFiltered(OrdersHandler.class, "k-unknown", "unknown name");
    }

    @Test
    void aFailedSendRetriesTheTasksAndNothingCommitsUntilItWorks() {
        failSends.set(1);
        push("a");

        ext.tester().step(OrdersHandler.class);
        assertThat(sent).isEmpty();
        assertThat(committed).isEmpty();
        assertThat(ext.tester().findTask(FollowUpHandler.class, "after-k-a")).isEmpty();

        ext.tester().drain(OrdersHandler.class);
        assertThat(sent).containsExactly(List.of("k-a:name-a"));
        assertThat(committed).containsExactly("name-a");
    }

    @Test
    void startFailsWhenTheSenderIsNotRegistered() throws SQLException {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             Varde varde = Varde.builder(db.dataSource()).handler(new OrdersHandler()).build()) {
            assertThatThrownBy(varde::start)
                .hasStackTraceContaining("The pipeline on topic 'orders' uses")
                .hasStackTraceContaining("AuditSender");
        }
    }
}
