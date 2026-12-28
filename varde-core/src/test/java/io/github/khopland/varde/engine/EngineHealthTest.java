package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.TaskDraft;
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

/** There is an issue above the limit, not at it, and it says by how much. */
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
    private VardeEngine producer(long maxTotal) {
        VardeEngine varde = (VardeEngine) node().processingEnabled(false).maxTotalQueueSize(maxTotal)
            .internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, TopicOptions.defaults()))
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
        try (VardeEngine varde = producer(10)) {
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
            assertThat(varde.health().status()).as("at the limit").isEqualTo(Status.UP);

            varde.push(draft("mail", "one more").build());
            assertThat(issues(varde, IssueKind.TOTAL_QUEUE_SIZE))
                .containsExactly(TopicIssue.ALL_TOPICS + ": total queue size 11 across 2 topic(s) exceeds max 10");
        }
    }

    @Test
    void aLimitCannotBeNegative() {
        assertThatThrownBy(() -> node().maxTotalQueueSize(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @CsvSource({ "4, false", "5, true" })
    void aNodeSaysThatItsPoolIsTooSmall(int slots, boolean tooMany) {
        try (VardeEngine varde = (VardeEngine) node().processingEnabled(false).maxDbInFlight(slots).build()) {
            varde.start();
            VardeHealth health = varde.health();
            assertThat(health.status()).as("only advice").isEqualTo(Status.UP);
            assertThat(health.diagnostics().stream().anyMatch(d -> d.code().equals("VRD-W501"))).isEqualTo(tooMany);
        }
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
