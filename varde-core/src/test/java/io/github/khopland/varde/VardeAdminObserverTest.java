package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeAdminObserverTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(pg.getJdbcUrl("postgres", "postgres"));
        cfg.setMaximumPoolSize(6);
        ds = new HikariDataSource(cfg);
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (ds != null) {
            ds.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @Test
    void recordsActorActionTargetAndAffectedCountForEveryMutation() throws Exception {
        TopicRef<String> topic = TopicRef.of("audit-orders", String.class);
        TopicRef<String> retired = TopicRef.of("audit-retired", String.class);
        List<VardeAdminObserver.Event> events = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable String> currentActor = new AtomicReference<>("default-bot");

        try (Varde varde = Varde.builder(ds)
            .schema("audit_core_test")
            .listenNotifications(false)
            .adminObserver(events::add)
            .adminActorResolver(currentActor::get)
            .topic(topic, TopicOptions.builder()
                .retryPolicy(RetryPolicy.none())
                .pollInterval(Duration.ofMillis(20))
                .build(), task -> {
                if (task.payload().startsWith("poison")) {
                    return Decision.deadLetter(new IllegalStateException("bad payload"));
                }
                return Decision.success();
            })
            .build()) {
            varde.start();
            VardeAdmin admin = varde.admin();

            // 1. pause & resume (default actor from resolver, then explicit withActor override)
            assertThat(admin.pause(topic)).isTrue();
            VardeAdminObserver.Event pauseEvt = events.getLast();
            assertThat(pauseEvt.actor()).isEqualTo("default-bot");
            assertThat(pauseEvt.action()).isEqualTo(VardeAdminObserver.Action.PAUSE);
            assertThat(pauseEvt.topic()).isEqualTo("audit-orders");
            assertThat(pauseEvt.selector()).isNull();
            assertThat(pauseEvt.taskIds()).isEmpty();
            assertThat(pauseEvt.affected()).isEqualTo(1);
            assertThat(pauseEvt.occurredAt()).isNotNull();

            // Second pause affects 0 rows but is still recorded
            assertThat(admin.withActor("saksbehandler-1").pause(topic)).isFalse();
            assertThat(events.getLast().actor()).isEqualTo("saksbehandler-1");
            assertThat(events.getLast().affected()).isEqualTo(0);

            // 2. reschedule, reprioritize, runNow, cancel (both task-id and selector forms)
            long t1 = varde.push(TaskDraft.of(topic, "k-1", "ok-1")).taskId();
            long t2 = varde.push(TaskDraft.of(topic, "k-2", "ok-2")).taskId();
            long t3 = varde.push(TaskDraft.of(topic, "k-3", "ok-3")).taskId();

            Instant later = Instant.now().plus(Duration.ofHours(2));
            assertThat(admin.withActor("ops-a").reschedule(later, t1)).isEqualTo(1);
            VardeAdminObserver.Event reschedEvt = events.getLast();
            assertThat(reschedEvt.actor()).isEqualTo("ops-a");
            assertThat(reschedEvt.action()).isEqualTo(VardeAdminObserver.Action.RESCHEDULE);
            assertThat(reschedEvt.taskIds()).containsExactly(t1);
            assertThat(reschedEvt.affected()).isEqualTo(1);
            assertThat(reschedEvt.details()).containsEntry("runAt", later.toString());

            assertThat(admin.withActor("ops-a").reprioritize(10, t2)).isEqualTo(1);
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.REPRIORITIZE);
            assertThat(events.getLast().taskIds()).containsExactly(t2);
            assertThat(events.getLast().details()).containsEntry("priority", "10");

            assertThat(admin.withActor("ops-b").runNow(t1)).isEqualTo(1);
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.RUN_NOW);
            assertThat(events.getLast().taskIds()).containsExactly(t1);
            assertThat(events.getLast().affected()).isEqualTo(1);

            VardeAdmin.Selector cancelSel = VardeAdmin.Selector.builder(topic).identifier("k-3").limit(10).build();
            assertThat(admin.withActor("ops-c").cancel(cancelSel)).isEqualTo(1);
            VardeAdminObserver.Event cancelSelEvt = events.getLast();
            assertThat(cancelSelEvt.actor()).isEqualTo("ops-c");
            assertThat(cancelSelEvt.action()).isEqualTo(VardeAdminObserver.Action.CANCEL);
            assertThat(cancelSelEvt.topic()).isEqualTo("audit-orders");
            assertThat(cancelSelEvt.selector()).isEqualTo(cancelSel);
            assertThat(cancelSelEvt.taskIds()).isEmpty();
            assertThat(cancelSelEvt.affected()).isEqualTo(1);

            assertThat(admin.cancel(t1, t2)).isEqualTo(2);
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.CANCEL);
            assertThat(events.getLast().taskIds()).containsExactly(t1, t2);
            assertThat(events.getLast().affected()).isEqualTo(2);

            // 3. resume, create dead letters, reviveWithPayload (never leaks raw payload), discardDeadLetters
            assertThat(admin.withActor("ops-d").resume(topic)).isTrue();
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.RESUME);
            assertThat(events.getLast().affected()).isEqualTo(1);

            long dl1 = varde.push(TaskDraft.of(topic, "dl-1", "poison-1")).taskId();
            long dl2 = varde.push(TaskDraft.of(topic, "dl-2", "poison-2")).taskId();
            long dl3 = varde.push(TaskDraft.of(topic, "dl-3", "poison-3")).taskId();
            awaitTrue(() -> admin.stats(topic).deadLetter() == 3);

            Optional<Long> revivedId = admin.withActor("saksbehandler-2")
                .reviveWithPayload(topic, dl1, "fixed-secret-fnr-12345678901");
            assertThat(revivedId).isPresent();
            VardeAdminObserver.Event revivePayloadEvt = events.getLast();
            assertThat(revivePayloadEvt.actor()).isEqualTo("saksbehandler-2");
            assertThat(revivePayloadEvt.action()).isEqualTo(VardeAdminObserver.Action.REVIVE_WITH_PAYLOAD);
            assertThat(revivePayloadEvt.topic()).isEqualTo("audit-orders");
            assertThat(revivePayloadEvt.taskIds()).containsExactly(dl1);
            assertThat(revivePayloadEvt.affected()).isEqualTo(1);
            assertThat(revivePayloadEvt.details()).containsEntry("newTaskId", revivedId.get().toString());
            assertThat(revivePayloadEvt.details().values()).noneMatch(v -> v.contains("12345678901"));

            assertThat(admin.withActor("saksbehandler-2").discardDeadLetters(dl2)).isEqualTo(1);
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.DISCARD_DEAD_LETTERS);
            assertThat(events.getLast().taskIds()).containsExactly(dl2);
            assertThat(events.getLast().affected()).isEqualTo(1);

            VardeAdmin.Selector discardSel = VardeAdmin.Selector.builder(topic).identifier("dl-3").limit(10).build();
            assertThat(admin.withActor("saksbehandler-3").discardDeadLetters(discardSel)).isEqualTo(1);
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.DISCARD_DEAD_LETTERS);
            assertThat(events.getLast().selector()).isEqualTo(discardSel);
            assertThat(events.getLast().affected()).isEqualTo(1);

            // Wait for revived task to succeed, then replay it
            awaitTrue(() -> admin.find(revivedId.get())
                .map(s -> "succeeded".equals(s.state()))
                .orElse(false));
            Instant completedAt = admin.find(revivedId.get()).orElseThrow().completedAt();
            assertThat(completedAt).isNotNull();
            Optional<Long> replayedId = admin.withActor("ops-replay").replay(revivedId.get(), completedAt);
            assertThat(replayedId).isPresent();
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.REPLAY);
            assertThat(events.getLast().taskIds()).containsExactly(revivedId.get());
            assertThat(events.getLast().affected()).isEqualTo(1);
            assertThat(events.getLast().details()).containsEntry("newTaskId", replayedId.get().toString());

            // 4. setRateLimit & clearRateLimit
            admin.withActor("ops-rl").setRateLimit(topic, 20, Duration.ofSeconds(1), 5);
            VardeAdminObserver.Event rlSet = events.getLast();
            assertThat(rlSet.actor()).isEqualTo("ops-rl");
            assertThat(rlSet.action()).isEqualTo(VardeAdminObserver.Action.SET_RATE_LIMIT);
            assertThat(rlSet.topic()).isEqualTo("audit-orders");
            assertThat(rlSet.affected()).isEqualTo(1);
            assertThat(rlSet.details())
                .containsEntry("permits", "20")
                .containsEntry("per", "PT1S")
                .containsEntry("burst", "5");

            assertThat(admin.withActor("ops-rl").clearRateLimit(topic)).isTrue();
            assertThat(events.getLast().action()).isEqualTo(VardeAdminObserver.Action.CLEAR_RATE_LIMIT);
            assertThat(events.getLast().affected()).isEqualTo(1);

            // 5. deleteTopic: refused when registered (no audit event), recorded when retired topic is deleted
            int countBeforeRefused = events.size();
            assertThatThrownBy(() -> admin.deleteTopic(topic))
                .isInstanceOf(VardeAdmin.TopicInUseException.class);
            assertThat(events).hasSize(countBeforeRefused);

            long retiredTask = varde.push(TaskDraft.of(retired, "ret-1", "v")).taskId();
            assertThat(admin.cancel(retiredTask)).isEqualTo(1);
            Optional<VardeAdmin.DeletedTopic> deleted = admin.withActor("admin-lead").deleteTopic(retired);
            assertThat(deleted).isPresent();
            VardeAdminObserver.Event delEvt = events.getLast();
            assertThat(delEvt.actor()).isEqualTo("admin-lead");
            assertThat(delEvt.action()).isEqualTo(VardeAdminObserver.Action.DELETE_TOPIC);
            assertThat(delEvt.topic()).isEqualTo("audit-retired");
            assertThat(delEvt.affected()).isEqualTo(2); // 1 topic row + 1 outcome row
            assertThat(delEvt.details())
                .containsEntry("deadLetters", "0")
                .containsEntry("outcomes", "1");
        }
    }

    @Test
    void compositeObserverIsolatesFailuresAndDoesNotBreakAdminMutation() {
        TopicRef<String> topic = TopicRef.of("audit-isolation", String.class);
        List<VardeAdminObserver.Event> secondObserverEvents = new CopyOnWriteArrayList<>();

        try (Varde varde = Varde.builder(ds)
            .schema("audit_isolation_test")
            .listenNotifications(false)
            .adminObserver(_ -> {
                throw new RuntimeException("audit sink temporarily unavailable");
            })
            .adminObserver(secondObserverEvents::add)
            .adminActorResolver(() -> {
                throw new RuntimeException("broken actor resolver");
            })
            .topic(topic, _ -> Decision.success())
            .build()) {
            varde.start();

            // Mutation still succeeds, second observer still runs, and broken actor resolver falls back to null
            assertThat(varde.admin().pause(topic)).isTrue();
            assertThat(secondObserverEvents).hasSize(1);
            assertThat(secondObserverEvents.getFirst().action()).isEqualTo(VardeAdminObserver.Action.PAUSE);
            assertThat(secondObserverEvents.getFirst().actor()).isNull();
            assertThat(secondObserverEvents.getFirst().affected()).isEqualTo(1);
        }
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
