package io.github.khopland.varde.junit;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.AdminAction.Kind;
import io.github.khopland.varde.AdminHistory;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdmin.ManualTask;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** {@link VardeAdmin#history()}: everything done by hand is there, with who did it, and nothing else is. */
class AdminHistoryTest {

    @VardeName("hist-orders")
    interface Orders extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.succeededRetentionDays(7);
        }
    }

    @VardeName("hist-mail")
    interface Mail extends TopicHandler<String> {}

    @VardeName("hist-retired")
    interface Retired extends TopicSpec<String> {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(AdminHistoryTest::handlers);

    private static void handlers(Varde.Builder builder) {
        builder.nodeName("node-1")
            .handler((Orders) task -> "dead".equals(task.payload())
                ? Decision.deadLetter(new IllegalStateException("refused")) : Decision.success())
            .handler((Mail) _ -> Decision.success());
    }

    private VardeAdmin admin() {
        return ext.varde().admin();
    }

    private VardeAdmin kari() {
        return admin().by("kari");
    }

    private List<AdminAction> all() {
        return admin().history().latest(null, 100);
    }

    private AdminAction only() {
        assertThat(all()).hasSize(1);
        return all().getFirst();
    }

    private long later(String identifier) {
        return ext.varde().push(TaskDraft.builder(Orders.class, identifier).payload("ok").delay(Duration.ofHours(1)).build()).taskId();
    }

    private long dead(String identifier) {
        long id = ext.varde().push(TaskDraft.of(Orders.class, identifier, "dead")).taskId();
        ext.tester().drain(Orders.class);
        return id;
    }

    @Test
    void everyChangeToATaskSaysWhoDidWhatAndWhen() {
        long task = later("a");
        Instant at = Instant.now().plus(Duration.ofHours(3)).truncatedTo(ChronoUnit.MILLIS);
        assertThat(kari().tasks(task).reprioritize(5)).isEqualTo(1);
        assertThat(kari().tasks(task).reschedule(at)).isEqualTo(1);
        assertThat(kari().tasks(task).suspend("the ERP is down")).isEqualTo(1);
        assertThat(kari().tasks(task).resume()).isEqualTo(1);
        long second = later("b");
        assertThat(kari().tasks(second).runNow()).isEqualTo(1);
        assertThat(kari().tasks(task).cancel()).isEqualTo(1);

        assertThat(all()).extracting(AdminAction::kind, AdminAction::who, AdminAction::topic, AdminAction::detail, AdminAction::taskIds)
            .containsExactly(
                tuple(Kind.CANCEL, "kari", "hist-orders", null, List.of(task)),
                tuple(Kind.RUN_NOW, "kari", "hist-orders", null, List.of(second)),
                tuple(Kind.RESUME, "kari", "hist-orders", null, List.of(task)),
                tuple(Kind.SUSPEND, "kari", "hist-orders", "the ERP is down", List.of(task)),
                tuple(Kind.RESCHEDULE, "kari", "hist-orders", "to " + at, List.of(task)),
                tuple(Kind.REPRIORITIZE, "kari", "hist-orders", "to 5", List.of(task)));
        assertThat(all()).allSatisfy(action -> {
            assertThat(action.tasks()).isEqualTo(1);
            assertThat(action.node()).isEqualTo("node-1");
            assertThat(action.batchId()).isNull();
            assertThat(action.at()).isBetween(Instant.now().minusSeconds(60), Instant.now().plusSeconds(60));
        });
        assertThat(admin().history().ofTask(second, null, 100)).extracting(AdminAction::kind).containsExactly(Kind.RUN_NOW);
    }

    @Test
    void aRevivedTaskAndItsCopyBothTellOfIt() {
        long first = dead("a");
        long second = dead("b");
        assertThat(kari().tasks(first, second).revive()).isEqualTo(2);
        AdminAction revive = only();
        assertThat(revive.kind()).isEqualTo(Kind.REVIVE);
        assertThat(revive.tasks()).isEqualTo(2);
        assertThat(revive.taskIds()).containsExactly(first, second);
        assertThat(revive.copyIds()).hasSize(2);

        // Asked about one of the tasks, by its old or its new id, it tells what became of that one
        for (long id : List.of(second, revive.copyIds().get(1))) {
            assertThat(admin().history().ofTask(id, null, 100)).singleElement().satisfies(action -> {
                assertThat(action.tasks()).isEqualTo(2);
                assertThat(action.taskIds()).containsExactly(second);
                assertThat(action.copyIds()).containsExactly(revive.copyIds().get(1));
            });
        }
    }

    @Test
    void repairsReplaysAndPushesByHandAreThere() {
        long task = dead("a");
        long repaired = kari().reviveWithPayload(Orders.class, task, "ok").orElseThrow();
        ext.tester().drain(Orders.class);
        long again = kari().replay(repaired).orElseThrow();
        long pushed = kari().topic(Orders.class).pushRaw(
            new ManualTask("by-hand", "json", null, Map.of(), Insertion.APPEND, null, true, null));

        assertThat(all()).extracting(AdminAction::kind, AdminAction::detail, AdminAction::taskIds, AdminAction::copyIds)
            .containsExactly(
                tuple(Kind.PUSH, null, List.of(pushed), List.of()),
                tuple(Kind.REPLAY, null, List.of(repaired), List.of(again)),
                tuple(Kind.REVIVE, "with a new payload", List.of(task), List.of(repaired)));
        assertThat(admin().history().ofTask(repaired, null, 100)).extracting(AdminAction::kind)
            .containsExactly(Kind.REPLAY, Kind.REVIVE);
    }

    @Test
    void changesToATopicAreThereAlsoWhenItIsDeleted() {
        kari().topic(Orders.class).pause("the ERP is down", null);
        kari().topic(Orders.class).resume();
        kari().topic(Orders.class).setRateLimit(100, Duration.ofSeconds(90), 20);
        kari().topic(Orders.class).clearRateLimit();
        ext.varde().push(TaskDraft.of(Retired.class, "a", "x"));
        kari().topic("hist-retired").tasks(admin().searchByIdentifier("a", 1).getFirst().taskId()).cancel();
        assertThat(kari().topic("hist-retired").delete()).isPresent();

        assertThat(admin().history().ofTopic("hist-orders", null, 100))
            .extracting(AdminAction::kind, AdminAction::who, AdminAction::detail, AdminAction::tasks).containsExactly(
                tuple(Kind.CLEAR_RATE_LIMIT, "kari", null, 0),
                tuple(Kind.SET_RATE_LIMIT, "kari", "100 per 1m30s, burst 20", 0),
                tuple(Kind.RESUME_TOPIC, "kari", null, 0),
                tuple(Kind.PAUSE_TOPIC, "kari", "the ERP is down", 0));
        assertThat(admin().history().ofTopic("hist-retired", null, 100)).extracting(AdminAction::kind, AdminAction::tasks)
            .containsExactly(tuple(Kind.DELETE_TOPIC, 0), tuple(Kind.CANCEL, 1));
    }

    @Test
    void theTasksOfACancelledBatchTellOfIt() {
        long batch = ext.varde().batches().pushAll("invoices",
            List.of(TaskDraft.of(Orders.class, "a", "ok"), TaskDraft.of(Mail.class, "b", "ok")), TaskDraft.of(Mail.class, "done", "ok"))
            .batchId();
        long member = admin().searchByIdentifier("b", 1).getFirst().taskId();
        assertThat(kari().batches().cancel(batch)).isTrue();
        assertThat(kari().batches().cancel(batch)).isFalse();

        assertThat(admin().history().ofTask(member, null, 100)).isEqualTo(all());
        assertThat(only()).satisfies(action -> {
            assertThat(action.kind()).isEqualTo(Kind.CANCEL_BATCH);
            assertThat(action.batchId()).isEqualTo(batch);
            assertThat(action.topic()).isNull();
            assertThat(action.detail()).isEqualTo("invoices");
            assertThat(action.tasks()).isEqualTo(2);
        });
    }

    /** The name also goes where the call would have put one, unless it has another. */
    @Test
    void whoIsTheNameOfTheApiOrElseThatOfTheCall() {
        long dead = dead("a");
        kari().topic(Orders.class).pause();
        kari().topic(Mail.class).pause(null, "ola");
        admin().topic(Mail.class).setRateLimit(1, Duration.ofSeconds(1), 1, "ola", null);
        kari().topic(Orders.class).setRateLimit(1, Duration.ofSeconds(1), 1);
        assertThat(kari().withQueryTimeout(Duration.ofSeconds(5)).tasks(dead).discard("useless", null)).isEqualTo(1);
        admin().topic(Mail.class).resume();

        assertThat(all()).extracting(AdminAction::kind, AdminAction::who).containsExactly(
            tuple(Kind.RESUME_TOPIC, null), tuple(Kind.DISCARD, "kari"), tuple(Kind.SET_RATE_LIMIT, "kari"),
            tuple(Kind.SET_RATE_LIMIT, "ola"), tuple(Kind.PAUSE_TOPIC, "kari"), tuple(Kind.PAUSE_TOPIC, "kari"));
        assertThat(admin().cluster().rateLimits()).extracting(VardeAdmin.RateLimitOverride::updatedBy).containsExactly("ola", "kari");
        assertThat(admin().searchByIdentifier("a", 1).getFirst().discardedBy()).isEqualTo("kari");
        kari().topic(Mail.class).pause(null, "ola");
        assertThat(admin().cluster().topics()).filteredOn(topic -> topic.pausedAt() != null)
            .extracting(VardeAdmin.TopicInfo::name, VardeAdmin.TopicInfo::pausedBy)
            .containsExactlyInAnyOrder(tuple("hist-orders", "kari"), tuple("hist-mail", "ola"));
        assertThatThrownBy(() -> admin().by(" ")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void oneCallIsOneActionForEachTopicAndListsTheFirstOfManyTasks() {
        long[] orders = LongStream.range(0, AdminAction.MAX_IDS + 5).map(i -> later("o" + i)).toArray();
        long mail = ext.varde().push(TaskDraft.of(Mail.class, "m", "ok")).taskId();
        assertThat(admin().tasks(LongStream.concat(LongStream.of(mail), LongStream.of(orders)).toArray()).cancel())
            .isEqualTo(orders.length + 1);

        assertThat(all()).extracting(AdminAction::topic, AdminAction::tasks).containsExactlyInAnyOrder(
            tuple("hist-orders", orders.length), tuple("hist-mail", 1));
        assertThat(admin().history().ofTopic("hist-orders", null, 1).getFirst().taskIds())
            .containsExactlyElementsOf(LongStream.of(orders).limit(AdminAction.MAX_IDS).boxed().toList());
        long last = orders[orders.length - 1];
        assertThat(admin().history().ofTask(last, null, 100)).singleElement()
            .satisfies(action -> assertThat(action.taskIds()).containsExactly(last));
    }

    @Test
    void nothingIsWrittenWhenNothingChangesOrNobodyDidIt() {
        long done = ext.varde().push(TaskDraft.of(Orders.class, "a", "ok")).taskId();
        long dead = dead("b");
        kari().tasks(done).cancel();
        kari().tasks(done).revive();
        kari().tasks(Selector.builder(Orders.class).limit(10).build()).runNow();
        kari().topic(Orders.class).resume();
        kari().topic(Orders.class).clearRateLimit();
        kari().topic("no-such-topic").pause();
        assertThat(kari().replay(dead)).isEmpty();
        assertThat(VardeEngine.unrecordedAdmin(ext.varde()).tasks(dead).revive()).isEqualTo(1);
        assertThat(all()).isEmpty();
    }

    @Test
    void anActionThatFailsLeavesNothing() {
        long task = later("a");
        assertThatThrownBy(() -> kari().topic(Orders.class).delete()).isInstanceOf(VardeAdmin.TopicInUseException.class);
        assertThatThrownBy(() -> kari().tasks(task).reprioritize(100_000)).isInstanceOf(IllegalArgumentException.class);
        kari().topic(Orders.class).setRateLimit(1, Duration.ofSeconds(1), 1);
        assertThatThrownBy(() -> kari().topic(Orders.class).setRateLimit(2, Duration.ofSeconds(1), 1, null, 7L))
            .isInstanceOf(VardeAdmin.RateLimitConflictException.class);
        assertThat(only().detail()).isEqualTo("1 per 1s, burst 1");
    }

    @Test
    void pagesGoBackInTime() {
        List<Long> tasks = Stream.of("a", "b", "c").map(this::later).toList();
        tasks.forEach(task -> kari().tasks(task).cancel());
        AdminHistory history = admin().history();
        List<AdminAction> page = history.latest(null, 2);
        assertThat(page).extracting(action -> action.taskIds().getFirst()).containsExactly(tasks.get(2), tasks.get(1));
        assertThat(history.latest(page.getLast().id(), 2)).extracting(action -> action.taskIds().getFirst())
            .containsExactly(tasks.getFirst());
        assertThat(history.ofTopic("hist-orders", page.getLast().id(), 2)).hasSize(1);
        assertThat(history.ofTask(tasks.getFirst(), page.getLast().id(), 2)).hasSize(1);
        assertThatThrownBy(() -> history.latest(null, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void withoutARetentionNothingIsWritten() {
        try (Varde off = Varde.builder(ext.dataSource()).processingEnabled(false).adminHistoryRetention(Duration.ZERO).build()) {
            off.start();
            assertThat(off.admin().topic("hist-orders").pause()).isTrue();
        }
        assertThat(all()).isEmpty();
    }
}
