package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.TaskKey;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** A {@link Pipeline} as a real topic's batch handler, and {@link Decision#filtered} end to end. */
class PipelineEngineTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("pipeline-orders", String.class);
    private static final TopicRef<String> BROKEN = TopicRef.of("pipeline-broken", String.class);
    private static final TaskKey<String> CUSTOMER = TaskKey.of("customer");

    private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();

    private final Pipeline<String> pipeline = Pipeline.<String>builder()
        .provideBatch(CUSTOMER, tasks -> {
            batchSizes.add(tasks.size());
            Map<Long, String> found = new LinkedHashMap<>();
            for (Task<String> task : tasks) {
                if (!"unknown".equals(task.payload())) {
                    found.put(task.id(), "customer-of-" + task.identifier());
                }
            }
            return found;
        }, Decision.filtered("no customer"))
        .requireEach(CUSTOMER, (task, customer) -> {
            // registered first, so the hook of a task a later step stops must not run
            task.onCommit(conn -> {
                try (PreparedStatement ps = conn.prepareStatement("INSERT INTO shipped (identifier, customer) VALUES (?, ?)")) {
                    ps.setString(1, task.identifier());
                    ps.setString(2, customer);
                    ps.executeUpdate();
                }
            });
            return Decision.success();
        })
        .withEach((task, s) -> "late".equals(task.payload()) ? Decision.filtered("order withdrawn") : Decision.success())
        .build();

    private final Pipeline<String> brokenPipeline = Pipeline.<String>builder()
        .provideEach(CUSTOMER, t -> "c-" + t.identifier())
        // Step tries to read CUSTOMER without declaring it -> SupplementException -> dead-lettered immediately
        .withEach((task, s) -> {
            s.get(CUSTOMER);
            return Decision.success();
        })
        .build();

    @RegisterExtension
    final VardeExtension varde = VardeExtension.create().configure(b -> b
        .topicBatch(ORDERS, TopicOptions.builder()
            .batchSize(10)
            .pollInterval(Duration.ofMillis(30))
            .build(), pipeline)
        .topicBatch(BROKEN, TopicOptions.builder()
            .batchSize(10)
            .pollInterval(Duration.ofMillis(30))
            .build(), brokenPipeline));

    @Test
    void filteredTasksAreRecordedWithTheirReasonAndSkipTheirCommitHooks() throws Exception {
        try (Connection conn = varde.dataSource().getConnection(); Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE shipped (identifier text PRIMARY KEY, customer text NOT NULL)");
        }

        varde.varde().pushAll(List.of(
            TaskDraft.of(ORDERS, "o1", "ok"),
            TaskDraft.of(ORDERS, "o2", "unknown"),
            TaskDraft.of(ORDERS, "o3", "late"),
            TaskDraft.of(ORDERS, "o4", "ok")));
        varde.awaitIdle(ORDERS, Duration.ofSeconds(10));

        List<VardeAdmin.CompletedTask> outcomes = varde.varde().admin().recentOutcomes(ORDERS, 10);
        assertThat(outcomes).extracting(VardeAdmin.CompletedTask::identifier, VardeAdmin.CompletedTask::outcome,
                VardeAdmin.CompletedTask::lastError)
            .containsExactlyInAnyOrder(
                org.assertj.core.groups.Tuple.tuple("o1", VardeAdmin.Outcome.SUCCEEDED, null),
                org.assertj.core.groups.Tuple.tuple("o2", VardeAdmin.Outcome.FILTERED, "no customer"),
                org.assertj.core.groups.Tuple.tuple("o3", VardeAdmin.Outcome.FILTERED, "order withdrawn"),
                org.assertj.core.groups.Tuple.tuple("o4", VardeAdmin.Outcome.SUCCEEDED, null));
        assertThat(varde.varde().admin().deadLetters(ORDERS, 10)).isEmpty();
        assertThat(batchSizes.stream().mapToInt(Integer::intValue).sum()).isEqualTo(4);

        List<String> shipped = new ArrayList<>();
        try (Connection conn = varde.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT identifier, customer FROM shipped ORDER BY identifier");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                shipped.add(rs.getString(1) + "=" + rs.getString(2));
            }
        }
        assertThat(shipped).containsExactly("o1=customer-of-o1", "o4=customer-of-o4");
    }

    @Test
    void supplementContractViolationDeadLettersImmediatelyWithoutRetrying() throws Exception {
        varde.varde().push(TaskDraft.of(BROKEN, "b1", "payload"));
        varde.awaitIdle(BROKEN, Duration.ofSeconds(10));

        List<VardeAdmin.DeadLetterTask> deadLetters = varde.varde().admin().deadLetters(BROKEN, 10);
        assertThat(deadLetters).hasSize(1);
        assertThat(deadLetters.getFirst().identifier()).isEqualTo("b1");
        assertThat(deadLetters.getFirst().failures()).isEqualTo(1);
        assertThat(deadLetters.getFirst().lastError()).contains("undeclared key TaskKey[customer]");
    }
}
