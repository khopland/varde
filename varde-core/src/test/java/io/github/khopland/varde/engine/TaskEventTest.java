package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Verifies the {@link TaskEvent} stream: rich per-task events, post-commit outcome timing,
 * {@link TaskEvent.LostClaim} for an uncommitted decision, and that observers written against the
 * per-topic callbacks keep receiving them through {@link VardeObserver#onEvent}'s default.
 */
class TaskEventTest {

    private static EmbeddedPostgres pg;
    private static HikariDataSource ds;

    @BeforeAll
    static void startPostgres() throws Exception {
        pg = EmbeddedPostgres.builder()
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .start();
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:postgresql://localhost:" + pg.getPort() + "/postgres");
        cfg.setUsername("postgres");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);
        SchemaMigrator.migrate(ds);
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

    /** Records full events. */
    private static final class Recorder implements VardeObserver {
        final List<TaskEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(TaskEvent event) {
            events.add(event);
        }

        <E extends TaskEvent> List<E> of(Class<E> type, String topic) {
            return events.stream()
                .filter(type::isInstance)
                .map(type::cast)
                .filter(e -> e.topic().equals(topic))
                .toList();
        }
    }

    /** An observer written before onEvent existed: only per-topic callbacks. */
    private static final class Legacy implements VardeObserver {
        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public void onPush(String topic, PushResult.Status status) {
            calls.add("push:" + topic + ":" + status);
        }

        @Override
        public void onClaim(String topic, int count) {
            calls.add("claim:" + topic + ":" + count);
        }

        @Override
        public void onComplete(String topic, Duration handlerDuration) {
            calls.add("complete:" + topic);
        }

        @Override
        public void onRetry(String topic, Duration handlerDuration) {
            calls.add("retry:" + topic);
        }

        @Override
        public void onDeadLetter(String topic, Duration handlerDuration) {
            calls.add("dead:" + topic);
        }

        @Override
        public void onLater(String topic, Duration handlerDuration) {
            calls.add("later:" + topic);
        }

        @Override
        public void onFiltered(String topic, Duration handlerDuration) {
            calls.add("filtered:" + topic);
        }

        long count(String prefix) {
            return calls.stream().filter(c -> c.startsWith(prefix)).count();
        }
    }

    private static TopicOptions fast() {
        return TopicOptions.builder().pollInterval(Duration.ofMillis(20)).build();
    }

    private static Varde withTopic(String node, String topic, TopicOptions options, TaskHandler<String> handler,
                                   VardeObserver... observers) {
        Varde.Builder b = Varde.builder(ds)
            .nodeName(node)
            .migrateSchema(false)
            .listenNotifications(false)
            .internalTopic(InternalTopic.of(topic, String.class, options, handler));
        for (VardeObserver o : observers) {
            b.observer(o);
        }
        return b.build();
    }

    @Test
    void successCarriesTaskContextAndStillDrivesLegacyCallbacks() {
        String topic = "ev-success";
        Recorder rec = new Recorder();
        Legacy legacy = new Legacy();
        try (Varde varde = withTopic("ev-success-node", topic, fast(), t -> Decision.success(), rec, legacy)) {
            varde.start();
            long id = varde.push(TaskDraft.builderInternal(topic, TypeRef.of(String.class), "order-1").payload("x").header("tenant", "t1").build()).taskId();

            await(Duration.ofSeconds(10), () -> !rec.of(TaskEvent.Completed.class, topic).isEmpty());

            TaskEvent.Pushed pushed = rec.of(TaskEvent.Pushed.class, topic).getFirst();
            assertThat(pushed.taskId()).isEqualTo(id);
            assertThat(pushed.identifier()).isEqualTo("order-1");
            assertThat(pushed.status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(pushed.parentId()).isNull();

            TaskEvent.Claimed claimed = rec.of(TaskEvent.Claimed.class, topic).getFirst();
            assertThat(claimed.runs()).extracting(TaskEvent.Run::taskId).containsExactly(id);

            TaskEvent.Completed done = rec.of(TaskEvent.Completed.class, topic).getFirst();
            TaskEvent.Run run = done.run();
            assertThat(run.taskId()).isEqualTo(id);
            assertThat(run.identifier()).isEqualTo("order-1");
            assertThat(run.headers()).containsEntry("tenant", "t1");
            assertThat(run.failures()).isZero();
            assertThat(run.claimToken()).isEqualTo(1);
            assertThat(run.sincePush().isNegative()).isFalse();
            assertThat(done.commitDuration()).isPositive();

            await(Duration.ofSeconds(5), () -> legacy.count("complete:" + topic) == 1);
            assertThat(legacy.calls).contains(
                "push:" + topic + ":ENQUEUED",
                "claim:" + topic + ":1",
                "complete:" + topic);
        }
    }

    @Test
    void exhaustedRetryIsReportedAsDeadLetterNotRetry() {
        String topic = "ev-exhaust";
        Recorder rec = new Recorder();
        Legacy legacy = new Legacy();
        TopicOptions options = TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard().attempts(2).withBackoff(Duration.ofMillis(1), Duration.ofMillis(1)))
            .build();
        TaskHandler<String> failing = t -> Decision.retry(new IllegalStateException("boom-" + t.failures()));
        try (Varde varde = withTopic("ev-exhaust-node", topic, options, failing, rec, legacy)) {
            varde.start();
            long id = varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "k", "x")).taskId();

            await(Duration.ofSeconds(15), () -> !rec.of(TaskEvent.DeadLettered.class, topic).isEmpty());

            List<TaskEvent.Retried> retried = rec.of(TaskEvent.Retried.class, topic);
            assertThat(retried).hasSize(1);
            TaskEvent.Retried r = retried.getFirst();
            assertThat(r.run().taskId()).isEqualTo(id);
            assertThat(r.counted()).isTrue();
            assertThat(r.nextRunAt()).isNotNull();
            assertThat(r.error()).hasMessage("boom-0");

            TaskEvent.DeadLettered dl = rec.of(TaskEvent.DeadLettered.class, topic).getFirst();
            assertThat(dl.exhausted()).isTrue();
            assertThat(dl.run().failures()).isEqualTo(1);
            assertThat(dl.run().claimToken()).isEqualTo(2);
            assertThat(dl.error()).hasMessage("boom-1");

            await(Duration.ofSeconds(5), () -> legacy.count("dead:" + topic) == 1);
            assertThat(legacy.count("retry:" + topic)).isEqualTo(1);
        }
    }

    @Test
    void directDeadLetterFilteredAndLaterOutcomes() {
        String topic = "ev-mixed";
        Recorder rec = new Recorder();
        AtomicBoolean laterDone = new AtomicBoolean();
        TaskHandler<String> handler = t -> switch (t.identifier()) {
            case "dl" -> Decision.deadLetter(new IllegalArgumentException("bad payload"));
            case "skip" -> Decision.filtered("not for us");
            case "wait" -> laterDone.getAndSet(true) ? Decision.success() : Decision.later(Duration.ofMillis(10));
            default -> Decision.success();
        };
        try (Varde varde = withTopic("ev-mixed-node", topic, fast(), handler, rec)) {
            varde.start();
            varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "dl", "x"));
            varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "skip", "x"));
            varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "wait", "x"));

            await(Duration.ofSeconds(15), () ->
                !rec.of(TaskEvent.DeadLettered.class, topic).isEmpty()
                    && !rec.of(TaskEvent.Filtered.class, topic).isEmpty()
                    && !rec.of(TaskEvent.Completed.class, topic).isEmpty());

            TaskEvent.DeadLettered dl = rec.of(TaskEvent.DeadLettered.class, topic).getFirst();
            assertThat(dl.exhausted()).isFalse();
            assertThat(dl.run().identifier()).isEqualTo("dl");
            assertThat(dl.error()).isInstanceOf(IllegalArgumentException.class);

            TaskEvent.Filtered f = rec.of(TaskEvent.Filtered.class, topic).getFirst();
            assertThat(f.reason()).isEqualTo("not for us");

            TaskEvent.Later later = rec.of(TaskEvent.Later.class, topic).getFirst();
            assertThat(later.run().identifier()).isEqualTo("wait");
            assertThat(later.delay()).isEqualTo(Duration.ofMillis(10));
        }
    }

    @Test
    void childPushCarriesLineage() {
        String parent = "ev-parent";
        String child = "ev-child";
        Recorder rec = new Recorder();
        try (Varde varde = Varde.builder(ds)
            .nodeName("ev-lineage-node")
            .migrateSchema(false)
            .listenNotifications(false)
            .observer(rec)
            .internalTopic(InternalTopic.of(parent, String.class, fast(), t -> {
                t.push(TaskDraft.ofInternal(child, TypeRef.of(String.class), "c-" + t.identifier(), "y"));
                return Decision.success();
            }))
            .internalTopic(InternalTopic.of(child, String.class, fast(), t -> Decision.success()))
            .build()) {
            varde.start();
            long parentId = varde.push(TaskDraft.ofInternal(parent, TypeRef.of(String.class), "p1", "x")).taskId();

            await(Duration.ofSeconds(10), () -> !rec.of(TaskEvent.Completed.class, child).isEmpty());

            TaskEvent.Pushed childPush = rec.of(TaskEvent.Pushed.class, child).getFirst();
            assertThat(childPush.identifier()).isEqualTo("c-p1");
            assertThat(childPush.parentId()).isEqualTo(parentId);
            assertThat(childPush.rootId()).isEqualTo(parentId);

            TaskEvent.Run childRun = rec.of(TaskEvent.Completed.class, child).getFirst().run();
            assertThat(childRun.parentId()).isEqualTo(parentId);
            assertThat(childRun.taskId()).isEqualTo(childPush.taskId());
        }
    }

    @Test
    void rolledBackCompletionIsReportedAsLostClaimThenRedelivered() {
        String topic = "ev-lost";
        Recorder rec = new Recorder();
        Legacy legacy = new Legacy();
        try (Varde varde = withTopic("ev-lost-node", topic, fast(), t -> Decision.success(), rec, legacy)) {
            AtomicBoolean lostOnce = new AtomicBoolean();
            ((VardeEngine) varde).testHooks().setLoseCommitPredicate((name, ids) ->
                name.equals(topic) && lostOnce.compareAndSet(false, true));
            varde.start();
            long id = varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "k", "x")).taskId();

            await(Duration.ofSeconds(10), () -> !rec.of(TaskEvent.Completed.class, topic).isEmpty());

            List<TaskEvent.LostClaim> lost = rec.of(TaskEvent.LostClaim.class, topic);
            assertThat(lost).hasSize(1);
            assertThat(lost.getFirst().run().taskId()).isEqualTo(id);
            assertThat(lost.getFirst().intended()).isInstanceOf(Decision.Success.class);

            TaskEvent.Completed done = rec.of(TaskEvent.Completed.class, topic).getFirst();
            assertThat(done.run().claimToken()).isGreaterThan(lost.getFirst().run().claimToken());

            await(Duration.ofSeconds(5), () -> legacy.count("complete:" + topic) == 1);
            assertThat(legacy.count("complete:" + topic)).isEqualTo(1);
        }
    }

    @Test
    void outcomeEventsFireOnlyAfterTheDecisionIsVisibleInPostgres() {
        String topic = "ev-after-commit";
        List<Boolean> rowGoneAtEvent = new CopyOnWriteArrayList<>();
        Predicate<Long> rowGone = id -> {
            try (var conn = ds.getConnection();
                 var ps = conn.prepareStatement("SELECT 1 FROM varde.run_queue WHERE task_id = ?")) {
                ps.setLong(1, id);
                try (var rs = ps.executeQuery()) {
                    return !rs.next();
                }
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };
        VardeObserver probe = new VardeObserver() {
            @Override
            public void onEvent(TaskEvent event) {
                if (event instanceof TaskEvent.Completed c) {
                    rowGoneAtEvent.add(rowGone.test(c.run().taskId()));
                }
            }
        };
        try (Varde varde = withTopic("ev-after-commit-node", topic, fast(), t -> Decision.success(), probe)) {
            varde.start();
            for (int i = 0; i < 5; i++) {
                varde.push(TaskDraft.ofInternal(topic, TypeRef.of(String.class), "k" + i, "x"));
            }
            await(Duration.ofSeconds(10), () -> rowGoneAtEvent.size() == 5);
            assertThat(rowGoneAtEvent).containsOnly(true);
        }
    }

    private static void await(Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within " + timeout);
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
