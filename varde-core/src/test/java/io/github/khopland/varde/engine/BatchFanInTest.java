package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Fan-in batches: children count in their own completion transaction, and exactly one callback,
 * picked by how the batch ended, is released when the last child finishes.
 */
class BatchFanInTest {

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
        cfg.setMaximumPoolSize(16);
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

    /** A callback run: which callback identifier ran, and the batch id from its header. */
    private record Fired(String identifier, long batchId, @Nullable Long parentId) {}

    private static final class Callbacks implements TaskHandler<String> {
        final List<Fired> fired = new CopyOnWriteArrayList<>();

        @Override
        public Decision handle(io.github.khopland.varde.Task<String> task) {
            OptionalLong id = BatchDraft.batchId(task);
            fired.add(new Fired(task.identifier(), id.orElse(-1), task.parentId()));
            return Decision.success();
        }
    }

    private static TopicOptions fast() {
        return TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .listeningPollInterval(Duration.ofMillis(50))
            .build();
    }

    private static TopicOptions fast(int concurrency) {
        return TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .listeningPollInterval(Duration.ofMillis(50))
            .concurrency(concurrency)
            .build();
    }

    private static BatchDraft.Builder withAllCallbacks(TopicRef<String> cb) {
        return BatchDraft.builder()
            .onCompleted(TaskDraft.of(cb, "completed", "c"))
            .onExhausted(TaskDraft.of(cb, "exhausted", "e"))
            .onDiscarded(TaskDraft.of(cb, "discarded", "d"))
            .onCancelled(TaskDraft.of(cb, "cancelled", "x"));
    }

    @Test
    void allChildrenSucceedReleasesOnCompletedOnceAndDropsTheOthers() {
        TopicRef<String> a = TopicRef.of("bt-ok-a", String.class);
        TopicRef<String> b = TopicRef.of("bt-ok-b", String.class);
        TopicRef<String> cb = TopicRef.of("bt-ok-cb", String.class);
        Callbacks callbacks = new Callbacks();
        try (Varde varde = Varde.builder(ds).nodeName("bt-ok").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), t -> Decision.success())
                .topic(b, fast(), t -> Decision.success())
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb)
                .add(TaskDraft.of(a, "a1", "1"))
                .add(TaskDraft.of(b, "b1", "2"))
                .add(TaskDraft.of(a, "a2", "3"))
                .build());

            assertThat(result.children()).hasSize(3);
            assertThat(result.children()).extracting(r -> r.taskId()).doesNotHaveDuplicates();

            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());

            assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
            assertThat(info.total()).isEqualTo(3);
            assertThat(info.pending()).isZero();
            assertThat(info.succeeded()).isEqualTo(3);
            assertThat(info.callbackTaskId()).isNotNull();

            sleep(300);
            assertThat(callbacks.fired).containsExactly(new Fired("completed", result.batchId(), null));
            // The callbacks that were not picked are removed from run_queue (their write-once task_body rows age out with the daily partition)
            assertThat(count("SELECT count(*) FROM varde.run_queue WHERE topic_id = "
                + "(SELECT id FROM varde.topic WHERE name = 'bt-ok-cb')")).isZero();
        }
    }

    @Test
    void deadLetteredChildReleasesOnExhausted() {
        TopicRef<String> a = TopicRef.of("bt-dl-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-dl-cb", String.class);
        Callbacks callbacks = new Callbacks();
        TaskHandler<String> handler = t -> "bad".equals(t.payload())
            ? Decision.deadLetter(new IllegalStateException("nope"))
            : Decision.success();
        try (Varde varde = Varde.builder(ds).nodeName("bt-dl").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), handler)
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(BatchDraft.builder()
                .add(TaskDraft.of(a, "ok", "ok"))
                .add(TaskDraft.of(a, "bad", "bad"))
                .onCompleted(TaskDraft.of(cb, "completed", "c"))
                .onFinished(TaskDraft.of(cb, "fallback", "f"))
                .build());

            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.EXHAUSTED);
            assertThat(info.succeeded()).isEqualTo(1);
            assertThat(info.deadLettered()).isEqualTo(1);

            // No onExhausted, so the onFinished fallback runs
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("fallback");
        }
    }

    @Test
    void cancelledChildReleasesOnCancelled() {
        TopicRef<String> a = TopicRef.of("bt-cx-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-cx-cb", String.class);
        Callbacks callbacks = new Callbacks();
        try (Varde varde = Varde.builder(ds).nodeName("bt-cx").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), t -> Decision.success())
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb)
                .add(TaskDraft.of(a, "now", "1"))
                .add(TaskDraft.builder(a, "later").payload("2").delay(Duration.ofHours(1)).build())
                .build());
            long later = result.children().get(1).taskId();

            await(Duration.ofSeconds(10), () -> varde.admin().batch(result.batchId()).orElseThrow().succeeded() == 1);
            assertThat(varde.admin().batch(result.batchId()).orElseThrow().isFinished()).isFalse();
            assertThat(varde.admin().cancel(later)).isEqualTo(1);

            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.CANCELLED);
            assertThat(info.cancelled()).isEqualTo(1);
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("cancelled");
        }
    }

    @Test
    void revivingADeadLetterBeforeTheBatchFinishesPutsItBackToPending() {
        TopicRef<String> a = TopicRef.of("bt-rv-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-rv-cb", String.class);
        Callbacks callbacks = new Callbacks();
        Map<String, Integer> attempts = new ConcurrentHashMap<>();
        TaskHandler<String> failsFirst = t -> attempts.merge(t.identifier(), 1, Integer::sum) == 1
            && "flaky".equals(t.identifier())
            ? Decision.deadLetter(new IllegalStateException("first time"))
            : Decision.success();
        try (Varde varde = Varde.builder(ds).nodeName("bt-rv").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), failsFirst)
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb)
                .add(TaskDraft.of(a, "flaky", "1"))
                .add(TaskDraft.builder(a, "slow").payload("2").delay(Duration.ofHours(1)).build())
                .build());
            long flaky = result.children().get(0).taskId();
            long slow = result.children().get(1).taskId();

            await(Duration.ofSeconds(10), () -> varde.admin().batch(result.batchId()).orElseThrow().deadLettered() == 1);
            assertThat(varde.admin().reviveDeadLetters(flaky)).isEqualTo(1);
            await(Duration.ofSeconds(10), () -> varde.admin().batch(result.batchId()).orElseThrow().succeeded() == 1);
            VardeAdmin.BatchInfo mid = varde.admin().batch(result.batchId()).orElseThrow();
            assertThat(mid.deadLettered()).isZero();
            assertThat(mid.pending()).isEqualTo(1);

            assertThat(varde.admin().runNow(slow)).isEqualTo(1);
            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
            assertThat(info.succeeded()).isEqualTo(2);
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("completed");
        }
    }

    @Test
    void discardingADeadLetterWhileTheBatchIsOpenEndsItAsDiscarded() {
        TopicRef<String> a = TopicRef.of("bt-ds-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-ds-cb", String.class);
        Callbacks callbacks = new Callbacks();
        TaskHandler<String> handler = t -> "bad".equals(t.identifier())
            ? Decision.deadLetter(new IllegalStateException("nope"))
            : Decision.success();
        try (Varde varde = Varde.builder(ds).nodeName("bt-ds").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), handler)
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb)
                .add(TaskDraft.of(a, "bad", "1"))
                .add(TaskDraft.builder(a, "slow").payload("2").delay(Duration.ofHours(1)).build())
                .build());
            long bad = result.children().get(0).taskId();
            long slow = result.children().get(1).taskId();

            await(Duration.ofSeconds(10), () -> varde.admin().batch(result.batchId()).orElseThrow().deadLettered() == 1);
            assertThat(varde.admin().discardDeadLetters(bad)).isEqualTo(1);
            assertThat(varde.admin().runNow(slow)).isEqualTo(1);

            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.DISCARDED);
            assertThat(info.discarded()).isEqualTo(1);
            assertThat(info.deadLettered()).isZero();
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("discarded");
        }
    }

    @Test
    void emptyBatchFinishesAtOnce() {
        TopicRef<String> cb = TopicRef.of("bt-empty-cb", String.class);
        Callbacks callbacks = new Callbacks();
        try (Varde varde = Varde.builder(ds).nodeName("bt-empty").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb).build());
            VardeAdmin.BatchInfo info = varde.admin().batch(result.batchId()).orElseThrow();
            assertThat(info.isFinished()).isTrue();
            assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            assertThat(callbacks.fired).containsExactly(new Fired("completed", result.batchId(), null));
        }
    }

    @Test
    void handlerStagedBatchCommitsWithTheParentAndCarriesLineage() {
        TopicRef<String> parent = TopicRef.of("bt-hs-parent", String.class);
        TopicRef<String> child = TopicRef.of("bt-hs-child", String.class);
        TopicRef<String> cb = TopicRef.of("bt-hs-cb", String.class);
        Callbacks callbacks = new Callbacks();
        List<Long> childParents = new CopyOnWriteArrayList<>();
        TaskHandler<String> fanOut = t -> {
            BatchDraft.Builder batch = BatchDraft.builder().onCompleted(TaskDraft.of(cb, "done", t.payload()));
            for (int i = 0; i < 5; i++) {
                batch.add(TaskDraft.of(child, "c" + i, "x"));
            }
            t.pushBatch(batch.build());
            return Decision.success();
        };
        TaskHandler<String> childHandler = t -> {
            childParents.add(t.parentId() == null ? -1 : t.parentId());
            return Decision.success();
        };
        try (Varde varde = Varde.builder(ds).nodeName("bt-hs").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(parent, fast(), fanOut)
                .topic(child, fast(), childHandler)
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            long parentId = varde.push(TaskDraft.of(parent, "p", "album")).taskId();

            await(Duration.ofSeconds(15), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(childParents).hasSize(5).containsOnly(parentId);
            Fired fired = callbacks.fired.getFirst();
            assertThat(callbacks.fired).hasSize(1);
            assertThat(fired.identifier()).isEqualTo("done");
            assertThat(fired.parentId()).isEqualTo(parentId);
            VardeAdmin.BatchInfo info = varde.admin().batch(fired.batchId()).orElseThrow();
            assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
            assertThat(info.succeeded()).isEqualTo(5);
        }
    }

    @Test
    void manyChildrenOnTwoNodesReleaseExactlyOneCallback() {
        TopicRef<String> a = TopicRef.of("bt-many-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-many-cb", String.class);
        Callbacks callbacks = new Callbacks();
        TaskHandler<String> handler = t -> Decision.success();
        try (Varde n1 = Varde.builder(ds).nodeName("bt-many-1").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(8), handler)
                .topic(cb, fast(), callbacks)
                .build();
             Varde n2 = Varde.builder(ds).nodeName("bt-many-2").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(8), handler)
                .topic(cb, fast(), callbacks)
                .build()) {
            n1.start();
            n2.start();
            List<Long> batchIds = new ArrayList<>();
            for (int k = 0; k < 4; k++) {
                BatchDraft.Builder batch = withAllCallbacks(cb);
                for (int i = 0; i < 150; i++) {
                    batch.add(TaskDraft.of(a, "k" + k + "-" + i, "x"));
                }
                batchIds.add(n1.pushBatch(batch.build()).batchId());
            }

            await(Duration.ofSeconds(30), () -> callbacks.fired.size() >= 4);
            sleep(500);
            assertThat(callbacks.fired).hasSize(4);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsOnly("completed");
            assertThat(callbacks.fired).extracting(Fired::batchId).containsExactlyInAnyOrderElementsOf(batchIds);
            for (long id : batchIds) {
                VardeAdmin.BatchInfo info = n1.admin().batch(id).orElseThrow();
                assertThat(info.succeeded()).isEqualTo(150);
                assertThat(info.pending()).isZero();
            }
        }
    }

    @Test
    void singularChildrenCountThroughTheLaneCompletionPath() {
        TopicRef<String> a = TopicRef.of("bt-sg-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-sg-cb", String.class);
        Callbacks callbacks = new Callbacks();
        TopicOptions singular = TopicOptions.builder()
            .pollInterval(Duration.ofMillis(20))
            .listeningPollInterval(Duration.ofMillis(50))
            .ordering(Ordering.SINGULAR)
            .concurrency(4)
            .build();
        try (Varde varde = Varde.builder(ds).nodeName("bt-sg").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, singular, t -> Decision.success())
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchDraft.Builder batch = withAllCallbacks(cb);
            for (int i = 0; i < 40; i++) {
                batch.add(TaskDraft.of(a, "key-" + (i % 5), "x"));
            }
            BatchResult result = varde.pushBatch(batch.build());

            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.COMPLETED);
            assertThat(info.succeeded()).isEqualTo(40);
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("completed");
        }
    }

    @Test
    void expiredChildEndsTheBatchAsExhausted() {
        TopicRef<String> a = TopicRef.of("bt-ttl-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-ttl-cb", String.class);
        Callbacks callbacks = new Callbacks();
        try (Varde varde = Varde.builder(ds).nodeName("bt-ttl").migrateSchema(false).managePartitions(false)
                .listenNotifications(false)
                .topic(a, fast(), t -> Decision.success())
                .topic(cb, fast(), callbacks)
                .build()) {
            varde.start();
            BatchResult result = varde.pushBatch(withAllCallbacks(cb)
                .add(TaskDraft.builder(a, "stale").payload("1")
                    .delay(Duration.ofHours(1)).ttl(Duration.ofMillis(1)).build())
                .build());
            sleep(50);
            ((VardeEngine) varde).runHousekeepingOnce();

            VardeAdmin.BatchInfo info = awaitFinished(varde, result.batchId());
            assertThat(info.result()).isEqualTo(BatchDraft.Result.EXHAUSTED);
            assertThat(info.expired()).isEqualTo(1);
            await(Duration.ofSeconds(10), () -> !callbacks.fired.isEmpty());
            sleep(300);
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("exhausted");
        }
    }

    @Test
    void rejectsDraftsThatWouldMakeTheCountWrong() {
        TopicRef<String> a = TopicRef.of("bt-val-a", String.class);
        assertThatThrownBy(() -> BatchDraft.builder().add(TaskDraft.builder(a, "x").dedupKey("d").build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BatchDraft.builder().add(TaskDraft.builder(a, "x").coalesce().build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BatchDraft.builder()
                .onCompleted(TaskDraft.builder(a, "x").delay(Duration.ofSeconds(1)).build()))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BatchDraft.builder()
                .onCompleted(TaskDraft.builder(a, "x").header(BatchDraft.BATCH_ID_HEADER, "1").build()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void releasedCallbackWakesWorkerImmediatelyViaNotify() {
        TopicRef<String> a = TopicRef.of("bt-notify-a", String.class);
        TopicRef<String> cb = TopicRef.of("bt-notify-cb", String.class);
        Callbacks callbacks = new Callbacks();
        TopicOptions slowPoll = TopicOptions.builder()
            .concurrency(1)
            .pollInterval(Duration.ofSeconds(30))
            .listeningPollInterval(Duration.ofSeconds(30))
            .build();
        try (Varde varde = Varde.builder(ds).nodeName("bt-notify").migrateSchema(false).managePartitions(false)
                .listenNotifications(true)
                .topic(a, fast(), t -> Decision.success())
                .topic(cb, slowPoll, callbacks)
                .build()) {
            varde.start();
            // Give LISTEN connection a moment to attach before pushing
            sleep(250);
            BatchResult result = varde.pushBatch(BatchDraft.builder()
                .add(TaskDraft.of(a, "c1", "1"))
                .onCompleted(TaskDraft.of(cb, "done", "ok"))
                .build());
            awaitFinished(varde, result.batchId());
            // With 30s poll interval, finishing well within 5s proves pg_notify woke the callback worker
            await(Duration.ofSeconds(5), () -> !callbacks.fired.isEmpty());
            assertThat(callbacks.fired).extracting(Fired::identifier).containsExactly("done");
        }
    }

    private static VardeAdmin.BatchInfo awaitFinished(Varde varde, long batchId) {
        await(Duration.ofSeconds(15), () -> varde.admin().batch(batchId).orElseThrow().isFinished());
        return varde.admin().batch(batchId).orElseThrow();
    }

    private static long count(String sql) {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Condition not met within " + timeout);
            }
            sleep(10);
        }
    }
}
