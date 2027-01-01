package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.ManualTask;
import io.github.khopland.varde.QueueState;
import io.github.khopland.varde.QueuedTask;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskAdmin;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicAdmin;
import io.github.khopland.varde.TopicInUseException;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.InternalTopic;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Calls that make no sense, or that mean no task at all, change nothing. */
class RefusedCallsTest {

    private static HikariDataSource ds;
    private static Varde varde;
    private static VardeAdmin admin;

    @BeforeAll
    static void start() throws Exception {
        ds = TestDb.create(4);
        TopicOptions options = TopicOptions.builder().retention(Retention.allOutcomes(Duration.ofDays(1))).build();
        varde = Varde.builder(ds).nodeName("n").migrateSchema(false).listenNotifications(false).producerOnly()
            .maxPayloadBytes(100).internalTopic(InternalTopic.producerOnly("mail", TestDb.STRING, options)).build();
        varde.start();
        admin = varde.admin();
        varde.push(draft("first"));
    }

    @AfterAll
    static void stop() {
        varde.close();
        ds.close();
    }

    private static TaskDraft<String> draft(String key) {
        return TaskDraft.ofInternal("mail", TestDb.STRING, key, "v");
    }

    private static void refused(String message, ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(message);
    }

    // ---- pushes ----

    @ParameterizedTest
    @EnumSource(value = Insertion.class, names = {"REPLACE", "REPLACE_WAITING"})
    void aTopicSaysWhetherATaskMayReplaceAnother(Insertion insertion) {
        refused("VRD-E206", () -> varde.push(draft("k").toBuilder().insertion(insertion).build()));
        refused("replaceable(true)", () -> varde.push(draft("k").toBuilder().insertion(insertion).build()));
    }

    @Test
    void aKeyHasNoNulCharacters() {
        refused("fairnessKey must not contain NUL", () -> varde.push(draft("k").toBuilder().fairnessKey("a\0b").build()));
        refused("identifier must not contain NUL", () -> admin.topic("mail").pushRaw(List.of(raw("a\0b", new byte[0], false, null))));
    }

    /** The options of a topic that this node does not know are in the database, which refuses the second statement here. */
    @Test
    void aPushOfSeveralKindsIsAllOrNothing() {
        TaskDraft<String> first = TaskDraft.ofInternal("elsewhere", TestDb.STRING, "a", "v");
        varde.push(first);
        refused("REPLACE pushes need a topic declared with", () -> varde.pushAll(List.of(first.toBuilder().identifier("b").build(),
            first.toBuilder().insertion(Insertion.REPLACE).build())));
        assertThat(admin.topic("elsewhere").queuedTasks(null, 0, 10)).extracting(QueuedTask::identifier).containsExactly("a");
    }

    private static ManualTask raw(String key, byte[] payload, boolean suspended, @Nullable String reason) {
        return ManualTask.builder(key).contentType("txt").payload(payload).suspended(suspended).suspendReason(reason).build();
    }

    // ---- batches ----

    static Stream<UnaryOperator<TaskDraft.Builder<String>>> whatAnOnCompleteTaskCannotHave() {
        return Stream.of(b -> b.insertion(Insertion.COALESCE), b -> b.dedupKey("d"), b -> b.delay(Duration.ofSeconds(1)),
            b -> b.runAt(Instant.now()), b -> b.ttl(Duration.ofHours(1)), b -> b.priority(1), b -> b.suspended(),
            b -> b.batch(1), b -> b.fairnessKey("f"));
    }

    @ParameterizedTest
    @MethodSource("whatAnOnCompleteTaskCannotHave")
    void anOnCompleteTaskIsAPlainOne(UnaryOperator<TaskDraft.Builder<String>> with) {
        TaskDraft<String> callback = with.apply(draft("done").toBuilder()).build();
        String message = "An onComplete task takes an identifier, payload and headers only (topic 'mail', identifier 'done')";
        refused(message, () -> varde.batches().create("b").onComplete(callback));
        refused(message, () -> varde.batches().pushAll("b", List.of(draft("k")), callback));
    }

    @Test
    void aBatchHasANameAndExists() {
        refused("batch name must not be blank", () -> varde.batches().create(" "));
        refused("batch name must not contain NUL", () -> varde.batches().create("a\0"));
        refused("batch name must not be blank", () -> varde.batches().pushAll(" ", List.of(draft("k")), draft("done")));
        refused("Batch 4711 does not exist", () -> varde.batches().seal(4711));
        assertThat(varde.batches().cancel(4711)).isFalse();
        assertThat(admin.batches().cancel(4711)).isFalse();
        assertThat(varde.batches().get(4711)).isEmpty();
    }

    // ---- admin ----

    @Test
    void aLimitIsAtLeastOne() {
        TopicAdmin mail = admin.topic("mail");
        Instant now = Instant.now();
        List<ThrowingCallable> calls = List.of(() -> admin.lineage(1, 0), () -> admin.searchByIdentifier("first", 0),
            () -> mail.deadLetters(0), () -> mail.deadLetters(0, 0), () -> mail.queuedTasks(null, 0, 0), () -> mail.activeTasks(0),
            () -> admin.cluster().queuedTasks(null, 0, 0),
            () -> mail.recentOutcomes(0), () -> mail.outcomes(now.minusSeconds(1), now, TaskOutcome.SUCCEEDED, null, 0));
        assertThat(calls).allSatisfy(call -> refused("limit must be >= 1", call));
        assertThat(admin.searchByIdentifier("first", 1)).hasSize(1);
        assertThat(mail.queuedTasks(null, 0, 1)).hasSize(1);
    }

    @Test
    void theQueueOfAllTopicsHasPages() {
        TaskDraft<String> elsewhere = TaskDraft.ofInternal("elsewhere", TestDb.STRING, "b", "v");
        long before = varde.push(draft("a")).taskId();
        long ready = varde.push(draft("b")).taskId();
        long later = varde.push(elsewhere.toBuilder().delay(Duration.ofDays(1)).build()).taskId();
        long last = varde.push(draft("c")).taskId();

        ClusterAdmin cluster = admin.cluster();
        assertThat(cluster.queuedTasks(null, before, 10)).extracting(QueuedTask::taskId).containsExactly(ready, later, last);
        assertThat(cluster.queuedTasks(null, before, 2)).extracting(QueuedTask::topic).containsExactly("mail", "elsewhere");
        assertThat(cluster.queuedTasks(null, later, 2)).extracting(QueuedTask::taskId).containsExactly(last);
        assertThat(cluster.queuedTasks(QueueState.SCHEDULED, 0, 10)).extracting(QueuedTask::taskId).containsExactly(later);
        assertThat(cluster.queuedTasks(QueueState.READY, before, 10)).extracting(QueuedTask::taskId).containsExactly(ready, last);
        assertThat(admin.topic("mail").queuedTasks(null, before, 10)).extracting(QueuedTask::taskId).containsExactly(ready, last);
        assertThat(admin.tasks(before, ready, later, last).cancel()).isEqualTo(4);
    }

    @Test
    void anUnknownTaskHasNoLineage() {
        assertThat(admin.lineage(4711, 10)).isEmpty();
        long root = admin.searchByIdentifier("first", 1).getFirst().taskId();
        assertThat(admin.lineage(root, 10)).extracting(TaskSummary::taskId).containsExactly(root);
    }

    @Test
    void theLineageOfAChildStartsAtItsRoot() throws Exception {
        long root = varde.push(draft("root")).taskId();
        long child = varde.push(draft("child")).taskId();
        TestDb.update(ds, "UPDATE varde.run_queue SET root_id = " + root + ", parent_id = " + root + " WHERE task_id = " + child);
        for (long task : new long[] {root, child}) {
            assertThat(admin.lineage(task, 10)).extracting(TaskSummary::taskId).containsExactly(root, child);
        }
        assertThat(admin.tasks(root, child).cancel()).isEqualTo(2);
    }

    @Test
    void aWindowEndsAfterItStarts() {
        Instant now = Instant.now();
        refused("from must not be after to", () -> admin.cluster().outcomeCounts(now, now.minusMillis(1)));
        assertThat(admin.cluster().outcomeCounts(now, now)).isEmpty();
    }

    private static final TopicRef<String> MAIL = TopicRef.of("mail", String.class);

    @Test
    void aPayloadHasALimitForAdminsToo() throws Exception {
        String tooLong = "VRD-E403";
        refused(tooLong, () -> admin.topic("mail").pushRaw(List.of(raw("k", new byte[101], false, null))));
        long task = admin.topic("mail").pushRaw(List.of(raw("raw", new byte[100], true, "look at it first"))).getFirst();
        assertThat(admin.topic("mail").queuedTasks(null, 0, 10)).filteredOn(t -> t.taskId() == task).singleElement()
            .satisfies(t -> assertThat(t.suspendReason()).isEqualTo("look at it first"));
        assertThat(admin.tasks(task).cancel()).isEqualTo(1);
        TestDb.update(ds, "UPDATE varde.task_outcome SET outcome = 6 WHERE task_id = " + task);

        refused(tooLong, () -> admin.reviveWithPayload(MAIL, task, "x".repeat(101)));
        assertThat(admin.topic("mail").deadLetters(10)).hasSize(1);
        long revived = admin.reviveWithPayload(MAIL, task, null).orElseThrow();
        assertThat(TestDb.query(ds, "SELECT count(*) FROM varde.run_queue WHERE payload IS NULL AND task_id = " + revived)).isEqualTo(1);
        assertThat(admin.tasks(revived).cancel()).isEqualTo(1);
    }

    @Test
    void noIdsMeanNoTasks() {
        List<Function<TaskAdmin, Integer>> changes = List.of(TaskAdmin::revive, TaskAdmin::discard, TaskAdmin::runNow, TaskAdmin::cancel,
            t -> t.reschedule(Instant.now().plusSeconds(60)), t -> t.reprioritize(5), TaskAdmin::suspend, TaskAdmin::resume);
        assertThat(changes).allSatisfy(change -> {
            assertThat(change.apply(admin.tasks())).isZero();
            assertThat(change.apply(admin.topic("mail").tasks())).isZero();
        });
        assertThat(admin.topic("mail").pushRaw(List.of())).isEmpty();
        assertThat(admin.topic("mail").stats().ready()).isEqualTo(1);
    }

    @Test
    void aPriorityFitsItsColumn() {
        refused("priority out of smallint range: 32768", () -> admin.tasks(4711).reprioritize(32_768));
        refused("priority out of smallint range: -32769", () -> admin.tasks(4711).reprioritize(-32_769));
        long task = varde.push(draft("urgent")).taskId();
        for (int priority : List.of(32_767, -32_768)) {
            assertThat(admin.tasks(task).reprioritize(priority)).isEqualTo(1);
            assertThat(admin.topic("mail").queuedTasks(null, 0, 10)).filteredOn(t -> t.taskId() == task)
                .extracting(QueuedTask::priority).containsExactly(priority);
        }
        assertThat(admin.tasks(task).cancel()).isEqualTo(1);
    }

    @Test
    void aConcurrencyMakesSense() {
        TopicAdmin mail = admin.topic("mail");
        refused("perNode must be from 1 to 10000", () -> mail.setConcurrency(0));
        refused("perNode must be from 1 to 10000", () -> mail.setConcurrency(10_001));
        refused("globalMax must be from 1 to 1000000", () -> mail.setConcurrency(s -> s.globalMax(0)));
        refused("globalMax must be from 1 to 1000000", () -> mail.setConcurrency(s -> s.globalMax(1_000_001)));
        refused("batchSize must be from 1 to 10000", () -> mail.setConcurrency(s -> s.batchSize(0)));
        refused("batchSize must be from 1 to 10000", () -> mail.setConcurrency(s -> s.batchSize(10_001)));
        refused("At least one of perNode, globalMax, or batchSize must be set", () -> mail.setConcurrency(_ -> {}));
        refused("Unknown topic: nowhere", () -> admin.topic("nowhere").setConcurrency(1));
        assertThat(mail.concurrency()).isEmpty();
        assertThat(mail.clearConcurrency()).isFalse();
    }

    @Test
    void aTopicThatABatchWaitsToPushToIsNotDeleted() {
        TopicAdmin later = admin.topic("later");
        later.pushRaw(ManualTask.builder("k").contentType("txt").build());
        long batch = varde.batches().create("b").onComplete(TaskDraft.ofInternal("later", TestDb.STRING, "done", "v")).open();
        assertThat(admin.searchByIdentifier("k", 1)).singleElement().satisfies(task -> admin.tasks(task.taskId()).cancel());
        assertThatThrownBy(later::delete).isInstanceOf(TopicInUseException.class)
            .hasMessageContaining("receives the onComplete task of a batch");
        assertThat(varde.batches().cancel(batch)).isTrue();
        assertThat(later.delete()).isPresent();
        assertThat(later.delete()).isEmpty();
    }
}
