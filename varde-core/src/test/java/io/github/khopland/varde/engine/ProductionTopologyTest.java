package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Diagnosis.Problem;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExplanation.Cause;
import io.github.khopland.varde.TaskExplanation.Reason;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin.NodeInfo;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeHealth.IssueKind;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.extension.InternalTopic;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Producer-only nodes, and worker pools that run some of the topics of the same code. */
class ProductionTopologyTest {

    /** The topics of the application, which every deployment of it has handlers for. */
    private static final List<String> TOPICS = List.of("mail", "reports.fast", "reports.heavy");

    private HikariDataSource ds;

    @BeforeEach
    void createDatabase() throws Exception {
        ds = TestDb.create(10);
    }

    @AfterEach
    void closePool() {
        ds.close();
    }

    private Varde.Builder node(String name) {
        Varde.Builder builder = Varde.builder(ds).nodeName(name).migrateSchema(false);
        TOPICS.forEach(topic -> builder.internalTopic(InternalTopic.of(topic, TestDb.STRING, TopicOptions.defaults(), _ -> Decision.success())));
        return builder;
    }

    private static TaskDraft<String> draft(String topic, String key) {
        return TaskDraft.ofInternal(topic, TestDb.STRING, key, "v");
    }

    @Test
    void aProducerOnlyNodePushesAndAdministersButRunsNothing() throws Exception {
        try (CapturedLog log = new CapturedLog(); VardeEngine producer = (VardeEngine) node("web").producerOnly().build()) {
            TestDb.seed(ds, "mail", TopicOptions.defaults(), "old");
            TestDb.update(ds, "UPDATE varde.run_queue SET run_at = run_at - interval '61 seconds'");
            producer.start();

            assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.node")).as("no lease row").isZero();
            assertThat(producer.lifecycle.bus).isNotNull();
            assertThat(producer.lifecycle.bus.listens()).as("no LISTEN connection").isFalse();
            assertThat(producer.lifecycle.housekeeps()).isFalse();
            assertThat(producer.workers).isEmpty();
            assertThat(producer.processingTopicNames()).isEmpty();
            assertThat(log.lines("Tasks wait on topics that no running node handles")).as("the workers say so").isEmpty();

            long batch = producer.batches().create("import").open();
            long task = producer.push(TaskDraft.builderInternal("reports.fast", TestDb.STRING, "r").payload("v").batch(batch).build()).taskId();
            assertThat(producer.batches().get(batch).orElseThrow().total()).isEqualTo(1);
            assertThat(producer.admin().cluster().topics()).extracting(t -> t.name(), t -> t.processingLocally())
                .contains(tuple("mail", false), tuple("reports.fast", false));
            assertThat(producer.admin().find(task)).isPresent();

            VardeHealth health = producer.health();
            assertThat(health.producerOnly()).isTrue();
            assertThat(health.nodeId()).isZero();
            assertThat(health.lastHeartbeatAt()).isNull();
            assertThat(health.topicIssues()).extracting(VardeHealth.TopicIssue::topic, VardeHealth.TopicIssue::kind)
                .containsExactly(tuple("mail", IssueKind.NO_HANDLER));
            assertThat(health.status()).as("the workers are what is missing").isEqualTo(VardeHealth.Status.UP);

            Diagnosis diagnosis = producer.admin().diagnose();
            assertThat(diagnosis.findings()).filteredOn(f -> f.problem() == Problem.NO_NODE).singleElement()
                .satisfies(f -> assertThat(f.message()).startsWith("No node that runs tasks is running, and this one is producer-only. "))
                .satisfies(f -> assertThat(f.advice()).contains("not producer-only"));

            try (Varde worker = node("worker").build()) {
                worker.start();
                worker.admin().topic("reports.heavy").pause();
                long paused = producer.push(draft("reports.heavy", "h")).taskId();
                assertThat(producer.admin().explain(paused).orElseThrow().reasons()).extracting(Reason::cause, Reason::message)
                    .contains(tuple(Cause.NOT_HANDLED_HERE, "This node is producer-only, and other nodes run its tasks. Ask one of them "
                        + "whether a rate limit or its concurrency holds it back"));
                TestDb.await(() -> producer.admin().find(task).map(t -> t.completedAt() != null).orElse(true));
            }
        }
    }

    @Test
    void aProducerOnlyNodeRunsNoTopics() {
        assertThatThrownBy(() -> {
            try (Varde varde = node("web").producerOnly().includeTopics(List.of("mail")).build()) {
                varde.start();
            }
        }).isInstanceOf(VardeSetupException.class).hasMessageContaining("producer-only")
            .satisfies(e -> assertThat(((VardeSetupException) e).action()).contains("varde.worker.include-topics"));
    }

    @Test
    void workerPoolsOfTheSameCodeRunTheTopicsTheyAreGiven() throws Exception {
        try (VardeEngine heavy = (VardeEngine) node("heavy").includeTopics(List.of("reports.*")).excludeTopics(List.of("reports.fast"))
                .build();
             VardeEngine rest = (VardeEngine) node("rest").excludeTopics(List.of("reports.heavy")).build()) {
            heavy.start();
            assertThat(heavy.processingTopicNames()).containsExactly("reports.heavy");
            assertThat(heavy.admin().cluster().nodes()).extracting(NodeInfo::name, NodeInfo::topics)
                .containsExactly(tuple("heavy", List.of("reports.heavy")));

            long fast = heavy.push(draft("reports.fast", "f")).taskId();
            assertThat(heavy.admin().explain(fast).orElseThrow().reasons()).extracting(Reason::cause).containsExactly(Cause.NO_HANDLER);
            assertThat(heavy.admin().explain(fast).orElseThrow().reasons().getFirst().message()).contains("includeTopics or excludeTopics");

            rest.start();
            assertThat(rest.processingTopicNames()).containsExactlyInAnyOrder("mail", "reports.fast");
            assertThat(rest.admin().cluster().nodes()).extracting(NodeInfo::name, NodeInfo::topics).containsExactly(
                tuple("rest", List.of("mail", "reports.fast")), tuple("heavy", List.of("reports.heavy")));
            TestDb.await(() -> rest.admin().find(fast).map(t -> t.completedAt() != null).orElse(true));

            rest.admin().topic("mail").pause();
            long mail = heavy.push(draft("mail", "m")).taskId();
            List<Reason> reasons = heavy.admin().explain(mail).orElseThrow().reasons();
            assertThat(reasons).extracting(Reason::cause).containsExactly(Cause.TOPIC_PAUSED, Cause.NOT_HANDLED_HERE);
            assertThat(reasons.getLast().message()).isEqualTo("This node's includeTopics and excludeTopics leave the topic out, and "
                + "other nodes run its tasks. Ask one of them whether a rate limit or its concurrency holds it back");
            assertThat(heavy.health().status()).isEqualTo(VardeHealth.Status.UP);
        }
    }
}
