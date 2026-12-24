package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.DeletedTopic;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import io.github.khopland.varde.VardeAdmin.TaskSummary;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What the admin API finds, and how it puts numbers and missing names into words. */
class AdminWordsTest {

    private HikariDataSource ds;
    private Varde varde;

    @BeforeEach
    void start() throws Exception {
        ds = TestDb.create(4);
        varde = Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).processingEnabled(false).build();
        varde.start();
    }

    @AfterEach
    void stop() {
        varde.close();
        ds.close();
    }

    private List<Long> push(int tasks) {
        return varde.pushAll(IntStream.range(0, tasks).mapToObj(i -> TaskDraft.ofInternal("mail", TestDb.STRING, "k" + i, "v")).toList())
            .stream().map(PushResult::taskId).toList();
    }

    private String explain(long task, Cause cause) {
        return varde.admin().explain(task).orElseThrow().reasons().stream().filter(reason -> reason.cause() == cause)
            .map(TaskExplanation.Reason::message).findFirst().orElse("not " + cause);
    }

    @Test
    void countsTheTasksAheadUpToTenThousand() {
        List<Long> tasks = push(10_002);
        assertThat(explain(tasks.get(1), Cause.QUEUE)).isEqualTo("There is 1 task of the topic ahead of it");
        assertThat(explain(tasks.get(2), Cause.QUEUE)).isEqualTo("There are 2 tasks of the topic ahead of it");
        assertThat(explain(tasks.get(9_999), Cause.QUEUE)).isEqualTo("There are 9999 tasks of the topic ahead of it");
        assertThat(explain(tasks.get(10_000), Cause.QUEUE)).isEqualTo("There are 10000 tasks or more of the topic ahead of it");
        assertThat(explain(tasks.get(10_001), Cause.QUEUE)).isEqualTo("There are 10000 tasks or more of the topic ahead of it");
    }

    @Test
    void doesWithoutWhatIsNotKnown() throws Exception {
        long task = push(1).getFirst();
        varde.admin().topic("mail").pause();
        assertThat(explain(task, Cause.TOPIC_PAUSED)).isEqualTo("The topic is paused");
        varde.admin().topic("mail").resume();

        TestDb.update(ds, "UPDATE varde.run_queue SET stage = 2, failures = 2, run_at = '2100-01-01T00:00:00Z'");
        assertThat(explain(task, Cause.SCHEDULED)).isEqualTo("It has failed 2 times, and is tried again at 2100-01-01T00:00:00Z");
        TestDb.update(ds, "UPDATE varde.run_queue SET failures = 0");
        assertThat(explain(task, Cause.SCHEDULED)).isEqualTo("It is due at 2100-01-01T00:00:00Z");

        TestDb.update(ds, "UPDATE varde.run_queue SET stage = 1, node_id = 4711");
        assertThat(explain(task, Cause.NODE_LOST)).isEqualTo("Node that is gone had it and stopped, so another node takes it over");
    }

    @Test
    void findsDeadLettersByWhenTheyDied() throws Exception {
        List<Long> tasks = push(4);
        varde.admin().tasks(tasks.stream().mapToLong(Long::longValue).toArray()).cancel();
        TestDb.update(ds, "UPDATE varde.task_outcome SET completed_at = now() - interval '2 days' WHERE identifier IN ('k0', 'k2')");
        TestDb.update(ds, "UPDATE varde.task_outcome SET outcome = 6 WHERE identifier IN ('k0', 'k1')");
        Instant yesterday = Instant.now().minus(Duration.ofDays(1));
        assertThat(found(SelectorScope.DEAD_LETTER, selector -> selector.deadAfter(yesterday))).containsExactly(tasks.get(1));
        assertThat(found(SelectorScope.DEAD_LETTER, selector -> selector.deadBefore(yesterday))).containsExactly(tasks.get(0));
        assertThat(found(SelectorScope.OUTCOME, selector -> selector.completedAfter(yesterday))).containsExactly(tasks.get(3));
        assertThat(found(SelectorScope.OUTCOME, selector -> selector.completedBefore(yesterday))).containsExactly(tasks.get(2));
    }

    private List<Long> found(SelectorScope scope, UnaryOperator<Selector.Builder> filter) {
        Selector selector = filter.apply(Selector.builder("mail").limit(10)).build();
        List<Long> found = varde.admin().query(scope, selector, false).stream().map(TaskSummary::taskId).toList();
        assertThat(varde.admin().count(scope, selector)).isEqualTo(found.size());
        return found;
    }

    @Test
    void cancelsABatchInAsManyRoundsAsItTakes() {
        List<TaskDraft<String>> drafts = IntStream.range(0, 2_001).mapToObj(i -> TaskDraft.ofInternal("mail", TestDb.STRING, "k" + i, "v")).toList();
        long batch = varde.batches().pushAll("b", drafts, TaskDraft.ofInternal("done", TestDb.STRING, "k", "v")).batchId();
        assertThat(varde.admin().batches().cancel(batch)).isTrue();
        assertThat(varde.batches().get(batch).orElseThrow().cancelled()).isEqualTo(2_001);
        assertThat(varde.admin().topic("mail").stats().ready()).isZero();
    }

    @Test
    void countsWhatADeletedTopicLeavesBehind() throws Exception {
        TopicOptions options = TopicOptions.builder().retention(Retention.allOutcomes(Duration.ofDays(1))).build();
        try (Varde producer = Varde.builder(ds).nodeName("p").migrateSchema(false).listenNotifications(false).processingEnabled(false)
                .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, options)).build()) {
            producer.start();
        }
        varde.admin().tasks(push(5_003).stream().mapToLong(Long::longValue).toArray()).cancel();
        TestDb.update(ds, "UPDATE varde.task_outcome SET outcome = 6 WHERE identifier IN ('k0', 'k1')");
        assertThat(varde.admin().topic("mail").delete()).contains(new DeletedTopic("mail", 2, 5_001));
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.task_outcome")).isZero();
    }
}
