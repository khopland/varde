package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeHealth.Status;
import io.github.khopland.varde.VardeHealth.TopicIssue;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** A topic has an issue above a limit of its policy, not at it, and the issue says by how much. */
class EngineHealthTest {

    private HikariDataSource ds;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(4);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Varde.Builder node() {
        return Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false);
    }

    /** A node that has the topic "mail", but runs nothing. */
    private VardeEngine producer(TopicHealthPolicy policy, long maxTotal) {
        VardeEngine varde = (VardeEngine) node().processingEnabled(false).maxTotalQueueSize(maxTotal)
            .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, TopicOptions.builder().healthPolicy(policy).build()))
            .internalTopic(InternalTopic.producerOnly("sms", TestDb.STRING, null)).build();
        varde.start();
        return varde;
    }

    private static TaskDraft.Builder<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v").toBuilder();
    }

    private static List<String> issues(VardeEngine varde, IssueKind kind) {
        VardeHealth health = varde.health();
        assertThat(health.status()).isEqualTo(health.topicIssues().isEmpty() ? Status.UP : Status.DEGRADED);
        return health.topicIssues().stream().filter(issue -> issue.kind() == kind).map(issue -> issue.topic() + ": " + issue.detail())
            .toList();
    }

    @Test
    void aQueueCountsWhateverIsNotFinished() throws Exception {
        try (VardeEngine varde = producer(TopicHealthPolicy.maxQueueSize(9), 10)) {
            for (int i = 0; i < 4; i++) {
                varde.push(draft("mail", "ready" + i).build());
            }
            for (int i = 0; i < 3; i++) {
                varde.push(draft("mail", "later" + i).delay(Duration.ofHours(1)).build());
            }
            varde.push(draft("mail", "held1").suspended().build());
            varde.push(draft("mail", "held2").suspended().build());
            TestDb.update(ds, "UPDATE varde.run_queue SET node_id = 7, stage = 1 WHERE identifier = 'ready0'");
            varde.push(draft("sms", "k").build());
            assertThat(varde.health().status()).as("both are at their limit").isEqualTo(Status.UP);

            varde.push(draft("mail", "one more").build());
            assertThat(issues(varde, IssueKind.QUEUE_SIZE))
                .containsExactly("mail: queue size 10 exceeds max 9 (ready=4, active=1, scheduled=3, suspended=2)");
            assertThat(issues(varde, IssueKind.TOTAL_QUEUE_SIZE))
                .containsExactly(TopicIssue.ALL_TOPICS + ": total queue size 11 across 2 topic(s) exceeds max 10");
        }
    }

    @ParameterizedTest
    @CsvSource({ "59, 59s", "60, 1m", "61, 1m1s", "3599, 59m59s", "3600, 1h", "5400, 90m", "7200, 2h" })
    void aTaskWaitsTooLong(long seconds, String text) throws Exception {
        try (VardeEngine varde = producer(TopicHealthPolicy.maxIdleTime(Duration.ofSeconds(seconds)), 100)) {
            varde.push(draft("mail", "a").build());
            varde.push(draft("mail", "b").build());
            assertThat(varde.health().status()).isEqualTo(Status.UP);
            TestDb.update(ds, "UPDATE varde.run_queue SET created_at = created_at - interval '3 hours' WHERE identifier = 'a'");
            assertThat(issues(varde, IssueKind.IDLE_TIME)).singleElement().asString()
                .matches("mail: oldest ready task waiting 3h\\S* \\(max " + text + ", 2 ready\\)|"
                    + "mail: oldest ready task waiting 180m\\d+s \\(max " + text + ", 2 ready\\)");
        }
    }

    /** Tasks that succeeded may leave nothing in the database, so the node counts its own. */
    @Test
    void aTopicFailsTooOften() throws Exception {
        for (Retention retention : List.of(Retention.none(), Retention.allOutcomes(Duration.ofDays(1)))) {
            String topic = retention.equals(Retention.none()) ? "forgets" : "remembers";
            TopicHealthPolicy policy = TopicHealthPolicy.builder().maxFailureRate(0.25).minSamples(3).build();
            try (VardeEngine varde = (VardeEngine) node().internalTopic(InternalTopic.of(topic, TestDb.STRING,
                    TopicOptions.builder().healthPolicy(policy).retention(retention).pollInterval(Duration.ofMillis(20)).build(),
                    task -> task.identifier().startsWith("bad") ? Decision.deadLetter(new IllegalStateException("no")) : Decision.success()))
                    .build()) {
                varde.start();
                run(varde, topic, "ok1", "bad1");
                assertThat(issues(varde, IssueKind.FAILURE_RATE)).as("too few to say").isEmpty();
                run(varde, topic, "ok2");
                assertThat(issues(varde, IssueKind.FAILURE_RATE)).as("just enough")
                    .containsExactly(topic + ": failure rate 33.3% (1/3) exceeds max 25.0%");
                run(varde, topic, "ok3");
                assertThat(issues(varde, IssueKind.FAILURE_RATE)).as("just at the limit").isEmpty();
                run(varde, topic, "bad2");
                assertThat(issues(varde, IssueKind.FAILURE_RATE))
                    .containsExactly(topic + ": failure rate 40.0% (2/5) exceeds max 25.0%");
            }
            if (topic.equals("remembers")) { // another node has not run any of them
                try (VardeEngine other = (VardeEngine) node().processingEnabled(false).internalTopic(InternalTopic.producerOnly(topic,
                        TestDb.STRING, TopicOptions.builder().healthPolicy(policy).retention(retention).build())).build()) {
                    other.start();
                    assertThat(issues(other, IssueKind.FAILURE_RATE))
                        .containsExactly("remembers: failure rate 40.0% (2/5) exceeds max 25.0%");
                }
            }
        }
    }

    private static void run(VardeEngine varde, String topic, String... keys) throws InterruptedException {
        for (String key : keys) {
            varde.push(draft(topic, key).build());
        }
        // A slot that has claimed a task is busy until it has counted it
        TestDb.await(() -> varde.admin().topic(topic).stats().ready() == 0 && !varde.<Boolean>onWorker(topic, TopicWorker::isBusy));
    }

    @Test
    void aNodeSaysThatItIsBusyAndLetsItsSlotGo() {
        try (VardeEngine varde = (VardeEngine) node().processingEnabled(false).maxDbInFlight(2).build()) {
            varde.start();
            for (int i = 0; i < 3; i++) {
                assertThat(varde.health().status()).isEqualTo(Status.UP);
            }
            assertThat(varde.tx.slots.availablePermits()).isEqualTo(2);

            assertThat(varde.tx.slots.tryAcquire(2)).isTrue();
            VardeHealth busy = varde.health();
            assertThat(busy.status()).isEqualTo(Status.DEGRADED);
            assertThat(busy.topicConfigDrifts()).containsExactly("dbInFlight saturated");
            assertThat(varde.tx.slots.availablePermits()).isZero();
            varde.tx.slots.release(2);

            Thread.currentThread().interrupt();
            assertThat(varde.health().status()).isEqualTo(Status.DOWN);
            assertThat(Thread.interrupted()).as("the caller hears of the interrupt").isTrue();
        }
    }
}
