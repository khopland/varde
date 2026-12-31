package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.InternalTopic;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Cached topic ids that are no longer valid (the push that created the topic rolled back, or another node deleted
 * it), the order of drafts of different kinds in one {@code pushAll}, and drafts that must be refused.
 */
class PushOrderAndTopicIdTest {

    private static final TypeRef<String> STRING = TypeRef.of(String.class);

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(8);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    // -----------------------------------------------------------------------
    // Cached topic ids
    // -----------------------------------------------------------------------

    /** One way to push, per SQL statement the engine has for it. */
    enum PushKind {
        SINGLE_APPEND(1, i -> builder("k" + i)),
        LEAN_BATCH(3, i -> builder("k" + i)),
        SIMPLE_BATCH(3, i -> builder("k" + i).header("h", "v")),
        DEDUP(2, i -> builder("k" + i).dedupKey("d" + i)),
        COALESCE(2, i -> builder("k" + i).coalesce()),
        COALESCE_MERGE(2, i -> builder("k" + i).coalesce((a, b) -> (a != null ? a : "") + "+" + (b != null ? b : ""))),
        DEBOUNCE(2, i -> builder("k" + i).debounce(Duration.ofSeconds(5), Duration.ofSeconds(30))),
        REPLACE(2, i -> builder("k" + i).replace()),
        MIXED(4, i -> i % 2 == 0 ? builder("k" + i) : builder("k" + i).replace()),
        SUSPENDED(1, i -> builder("k" + i).suspended("hold")),
        CHUNKED(PushPath.CHUNK + 5, i -> builder("k" + i));

        final int count;
        final IntFunction<TaskDraft.Builder<String>> draft;

        PushKind(int count, IntFunction<TaskDraft.Builder<String>> draft) {
            this.count = count;
            this.draft = draft;
        }

        List<TaskDraft<String>> drafts(String topic) {
            List<TaskDraft<String>> out = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                TaskDraft<String> d = draft.apply(i).build();
                TaskDraft.Builder<String> b = TaskDraft.builderInternal(topic, STRING, d.identifier())
                    .payload("v" + i).insertion(d.insertion()).dedupKey(d.dedupKey()).headers(d.headers());
                if (d.debounceQuietPeriod() != null && d.debounceMaxWait() != null) {
                    b.debounce(d.debounceQuietPeriod(), d.debounceMaxWait());
                }
                if (d.coalesceMerge() != null) {
                    b.coalesce(d.coalesceMerge());
                }
                out.add((d.suspended() ? b.suspended("hold") : b).build());
            }
            return out;
        }

        private static TaskDraft.Builder<String> builder(String identifier) {
            return TaskDraft.builderInternal("template", STRING, identifier);
        }
    }

    @ParameterizedTest
    @EnumSource(PushKind.class)
    void pushRecreatesATopicAnotherNodeDeleted(PushKind kind) throws Exception {
        String topic = "stale-" + kind.name().toLowerCase(java.util.Locale.ROOT).replace('_', '-');
        try (Varde pusher = producer("stale-pusher", topic); Varde admin = producer("stale-admin", "stale-other")) {
            pusher.start();
            admin.start();
            Integer staleId = engine(pusher).topicIds.get(topic);
            assertThat(staleId).isNotNull();
            assertThat(admin.admin().topic(topic).delete()).isPresent();

            List<PushResult> results = pusher.pushAll(kind.drafts(topic));

            assertThat(results).hasSize(kind.count)
                .allSatisfy(r -> assertThat(r.status()).isEqualTo(PushResult.Status.ENQUEUED));
            assertThat(query("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + staleId))
                .as("tasks of a topic that does not exist would never run").isZero();
            assertThat(query("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id"
                + " WHERE t.name = '" + topic + "'")).isEqualTo(kind.count);
            assertThat(engine(pusher).topicIds.get(topic)).isNotNull().isNotEqualTo(staleId);
        }
    }

    @ParameterizedTest
    @EnumSource(PushKind.class)
    void pushInACallersTransactionRecreatesATopicAnotherNodeDeleted(PushKind kind) throws Exception {
        String topic = "stale-tx-" + kind.name().toLowerCase(java.util.Locale.ROOT).replace('_', '-');
        try (Varde pusher = producer("stale-tx-pusher", topic); Varde admin = producer("stale-tx-admin", "stale-other")) {
            pusher.start();
            admin.start();
            Integer staleId = engine(pusher).topicIds.get(topic);
            assertThat(admin.admin().topic(topic).delete()).isPresent();

            try (Connection conn = ds.getConnection()) {
                conn.setAutoCommit(false);
                assertThat(pusher.on(conn).pushAll(kind.drafts(topic))).hasSize(kind.count);
                assertThat(engine(pusher).topicIds.get(topic)).as("not cached before the caller commits").isNull();
                conn.rollback();
                // The rolled back push took the new topic with it: pushing again starts from its name
                assertThat(pusher.on(conn).pushAll(kind.drafts(topic))).hasSize(kind.count);
                conn.commit();
                conn.setAutoCommit(true);
            }

            assertThat(query("SELECT count(*) FROM varde.run_queue WHERE topic_id = " + staleId)).isZero();
            assertThat(query("SELECT count(*) FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id"
                + " WHERE t.name = '" + topic + "'")).isEqualTo(kind.count);
        }
    }

    @Test
    void topicIdOfAPushThatRolledBackIsNotCached() throws Exception {
        String topic = "rolled-back";
        AtomicBoolean fail = new AtomicBoolean();
        JdbcProbe probe = new JdbcProbe();
        probe.before = sql -> {
            if (sql.contains("dedup") && fail.getAndSet(false)) {
                throw new SQLException("second statement refused", "42501");
            }
        };
        try (Varde pusher = Varde.builder(probe.wrap(ds)).nodeName("rolled-back-pusher")
                .migrateSchema(false).listenNotifications(false).producerOnly()
                .internalTopic(InternalTopic.producerOnly(topic, STRING, null)).build();
             Varde admin = producer("rolled-back-admin", "stale-other")) {
            pusher.start();
            admin.start();
            admin.admin().topic(topic).delete();
            engine(pusher).topicIds.remove(topic);

            // Two statements, so one transaction: the first creates the topic, the second fails
            List<TaskDraft<String>> twoKinds = List.of(
                draft(topic, "a", "v"),
                TaskDraft.builderInternal(topic, STRING, "b").payload("v").dedupKey("rolled-back-d").build());
            fail.set(true);
            assertThatThrownBy(() -> pusher.pushAll(twoKinds)).isInstanceOf(RuntimeException.class);
            assertThat(fail).as("the failure was injected").isFalse();
            assertThat(engine(pusher).topicIds).doesNotContainKey(topic);

            assertThat(pusher.pushAll(twoKinds)).hasSize(2);
            assertThat(query("SELECT count(*) FROM varde.run_queue q WHERE NOT EXISTS"
                + " (SELECT 1 FROM varde.topic t WHERE t.id = q.topic_id)")).isZero();
            assertThat(waiting(topic, "a")).containsExactly("v");
            assertThat(engine(pusher).topicIds).containsKey(topic);
        }
    }

    @Test
    void cancelPendingFindsTasksOfATopicThatWasDeletedAndRecreated() throws Exception {
        String topic = "stale-cancel";
        try (Varde stale = producer("stale-cancel-a", topic); Varde admin = producer("stale-cancel-b", "stale-other")) {
            stale.start();
            admin.start();
            assertThat(admin.admin().topic(topic).delete()).isPresent();
            admin.admin().topic(topic).pushRaw(
                VardeAdmin.ManualTask.builder("k").contentType("text").build());

            assertThat(stale.cancelPending(topic, "k")).isEqualTo(1);
            assertThat(stale.cancelPending(topic, "k")).isZero();
        }
    }

    // -----------------------------------------------------------------------
    // Order of mixed batches
    // -----------------------------------------------------------------------

    @Test
    void replaceSupersedesOnlyTheAppendsPushedBeforeIt() throws Exception {
        String topic = "order-replace";
        try (Varde varde = producer("order-replace", topic)) {
            varde.start();
            List<PushResult> results = varde.pushAll(List.of(
                draft(topic, "k1", "first"),
                draft(topic, "k2", "other"),
                TaskDraft.builderInternal(topic, STRING, "k1").payload("second").replace().build(),
                draft(topic, "k1", "third")));

            assertThat(waiting(topic, "k1")).containsExactly("second", "third");
            assertThat(waiting(topic, "k2")).containsExactly("other");
            assertThat(results).extracting(PushResult::status).containsOnly(PushResult.Status.ENQUEUED);
            assertThat(payloadOf(results.get(1).taskId())).isEqualTo("other");
            assertThat(payloadOf(results.get(2).taskId())).isEqualTo("second");
            assertThat(payloadOf(results.get(3).taskId())).isEqualTo("third");
            assertThat(query("SELECT outcome FROM varde.task_outcome WHERE task_id = " + results.get(0).taskId()))
                .as("superseded").isEqualTo(2);
        }
    }

    /** The first two drafts are written by one statement each, and the third could go with either of them. */
    @Test
    void aLaterPushOfTheSameKeyStaysBehindAnEarlierOne() throws Exception {
        String topic = "order-kinds";
        try (Varde varde = producer("order-kinds", topic)) {
            varde.start();
            List<PushResult> results = varde.pushAll(List.of(draft(topic, "other", "a"),
                draft(topic, "k", "coalesced").toBuilder().insertion(Insertion.COALESCE).build(), draft(topic, "k", "appended")));
            assertThat(results).extracting(PushResult::taskId).isSorted().doesNotHaveDuplicates();
            assertThat(waiting(topic, "k")).containsExactly("coalesced", "appended");

            long batch = varde.batches().create("b").open();
            TaskDraft<String> first = draft(topic, "x", "first").toBuilder().dedupKey("d").build();
            results = varde.pushAll(List.of(draft(topic, "y", "a"), first, draft(topic, "x", "member").toBuilder().batch(batch).build(),
                first.toBuilder().identifier("z").payload("second").build()));
            assertThat(results).extracting(PushResult::status).containsExactly(PushResult.Status.ENQUEUED, PushResult.Status.ENQUEUED,
                PushResult.Status.ENQUEUED, PushResult.Status.DEDUPLICATED);
            assertThat(results.get(3).taskId()).isEqualTo(results.get(1).taskId()).isLessThan(results.get(2).taskId());
            assertThat(waiting(topic, "x")).containsExactly("first", "member");
        }
    }

    /** COALESCE keeps the best of both, and REPLACE only the last. */
    @Test
    void whatIsLeftOfTwoPushesOfTheSameKey() throws Exception {
        String topic = "order-merged";
        try (Varde varde = producer("order-merged", topic)) {
            varde.start();
            for (Insertion insertion : List.of(Insertion.COALESCE, Insertion.REPLACE, Insertion.REPLACE_WAITING)) {
                String key = insertion.name();
                TaskDraft<String> urgent = draft(topic, key, "first").toBuilder().priority(5).insertion(insertion).build();
                varde.pushAll(List.of(urgent, urgent.toBuilder().payload("second").priority(1).build()));
                assertThat(waiting(topic, key)).containsExactly("second");
                assertThat(query("SELECT priority FROM varde.run_queue WHERE identifier = '" + key + "'"))
                    .isEqualTo(insertion == Insertion.COALESCE ? 5 : 1);
            }
        }
    }

    @Test
    void aSuspendedPushReplacesToo() throws Exception {
        String topic = "order-suspended";
        try (Varde varde = producer("order-suspended", topic)) {
            varde.start();
            varde.push(draft(topic, "k", "first"));
            varde.push(TaskDraft.builderInternal(topic, STRING, "k").payload("second").replace().suspended().build());
            assertThat(waiting(topic, "k")).containsExactly("second");
        }
    }

    /** Whatever the mix, one {@code pushAll} leaves the same tasks per key as pushing the drafts one by one. */
    @ParameterizedTest
    @EnumSource(Ordering.class)
    void mixedBatchEqualsPushingTheDraftsOneByOne(Ordering ordering) throws Exception {
        Random random = new Random(42);
        String name = "order-random-" + ordering.name().toLowerCase(java.util.Locale.ROOT);
        TopicOptions options = TopicOptions.builder().ordering(ordering).replaceable(true).build();
        try (Varde varde = Varde.builder(ds).nodeName(name).migrateSchema(false).listenNotifications(false)
            .producerOnly()
            .internalTopic(InternalTopic.producerOnly(name + "-batch", STRING, options))
            .internalTopic(InternalTopic.producerOnly(name + "-single", STRING, options))
            .build()) {
            varde.start();
            for (int round = 0; round < 60; round++) {
                List<TaskDraft<String>> batch = new ArrayList<>();
                List<String> described = new ArrayList<>();
                int n = 2 + random.nextInt(8);
                for (int i = 0; i < n; i++) {
                    String key = "r" + round + "-k" + random.nextInt(3);
                    String payload = "p" + i;
                    int kind = random.nextInt(4);
                    for (String topic : List.of(name + "-batch", name + "-single")) {
                        TaskDraft.Builder<String> b = TaskDraft.builderInternal(topic, STRING, key).payload(payload);
                        TaskDraft<String> d = switch (kind) {
                            case 0 -> b.build();
                            case 1 -> b.coalesce().build();
                            case 2 -> b.replace().build();
                            default -> b.dedupKey(key + "-d" + (i % 2)).build();
                        };
                        if (topic.endsWith("-batch")) {
                            batch.add(d);
                            described.add(List.of("append", "coalesce", "replace", "dedup").get(kind) + "(" + key + ")=" + payload);
                        } else {
                            varde.push(d);
                        }
                    }
                }
                assertThat(varde.pushAll(batch)).hasSize(n);
                for (int k = 0; k < 3; k++) {
                    String key = "r" + round + "-k" + k;
                    assertThat(waiting(name + "-batch", key)).as("%s after %s", key, described)
                        .isEqualTo(waiting(name + "-single", key));
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Refused drafts
    // -----------------------------------------------------------------------

    @Test
    void draftsWithContradictingOptionsAreRefused() {
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce().dedupKey("d").build())
            .withMessageContaining("dedupKey cannot be combined with COALESCE");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").replace().dedupKey("d").build())
            .withMessageContaining("dedupKey cannot be combined with REPLACE");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce().suspended().build())
            .withMessageContaining("suspended");

        Duration quiet = Duration.ofSeconds(5);
        Duration maxWait = Duration.ofSeconds(30);
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(Duration.ZERO, maxWait))
            .withMessageContaining("quietPeriod");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(Duration.ofSeconds(-1), maxWait))
            .withMessageContaining("quietPeriod");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(maxWait, quiet))
            .withMessageContaining("maxWait");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).dedupKey("d").build())
            .withMessageContaining("dedupKey");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).suspended().build())
            .withMessageContaining("suspended");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).batch(1L).build())
            .withMessageContaining("batch");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).delay(Duration.ofSeconds(1)).build())
            .withMessageContaining("delay");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).runAt(Instant.now()).build())
            .withMessageContaining("runAt");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).replace().build())
            .withMessageContaining("REPLACE");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").debounce(quiet, maxWait).insertion(Insertion.APPEND).build())
            .withMessageContaining("APPEND");

        java.util.function.BinaryOperator<String> merge = (a, b) -> a + b;
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce(merge).dedupKey("d").build())
            .withMessageContaining("dedupKey");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce(merge).suspended().build())
            .withMessageContaining("suspended");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce(merge).batch(1L).build())
            .withMessageContaining("batch");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce(merge).replace().build())
            .withMessageContaining("REPLACE");
        assertThatIllegalArgumentException()
            .isThrownBy(() -> TaskDraft.builderInternal("t", STRING, "k").coalesce(merge).insertion(Insertion.APPEND).build())
            .withMessageContaining("APPEND");
        TaskDraft<String> mergeDraft = TaskDraft.builderInternal("t", STRING, "k").payload("a").coalesce(merge).build();
        assertThat(mergeDraft.coalesceMerge()).isSameAs(merge);
        assertThat(mergeDraft.toBuilder().build()).isEqualTo(mergeDraft).hasSameHashCodeAs(mergeDraft);
        assertThat(mergeDraft.toBuilder().coalesce().build().coalesceMerge()).isNull();

        assertThat(TaskDraft.builderInternal("t", STRING, "k").dedupKey("d").suspended().build().suspended()).isTrue();
        assertThat(TaskDraft.builderInternal("t", STRING, "k").replace().suspended().build().suspended()).isTrue();
    }

    @Test
    void pushRawRefusesASuspendedCoalesce() throws Exception {
        try (Varde varde = producer("raw-refused", "raw-refused")) {
            varde.start();
            assertThatIllegalArgumentException().isThrownBy(() -> varde.admin().topic("raw-refused").pushRaw(
                VardeAdmin.ManualTask.builder("k").contentType("text").insertion(Insertion.COALESCE).suspended().build()));
            assertThat(waiting("raw-refused", "k")).isEmpty();
        }
    }

    /**
     * Uses a statement-level {@code AFTER INSERT} trigger on {@code run_queue} gated by an advisory lock to pause
     * strictly between {@code PUSH_DEDUP} and {@code DEDUP_RESOLVE} while another connection deletes the conflicting
     * task. Under READ COMMITTED, {@code DEDUP_RESOLVE} observes {@code task_id = 0}; {@code pushDedupGroup} must retry
     * only the unresolved key(s) cleanly and keep multi-key {@code pushAll} atomic in a single transaction.
     */
    @Test
    void dedupPushRetriesAtomicallyWhenConflictingTaskFinishesBetweenPushAndResolve() throws Exception {
        String topic = "dedup-resolve-race";
        long gateLock = 99887766L;
        try (Connection setup = ds.getConnection(); Statement st = setup.createStatement()) {
            st.execute("""
                CREATE TABLE IF NOT EXISTS public.test_dedup_gate (armed boolean NOT NULL)
                """);
            st.execute("DELETE FROM public.test_dedup_gate");
            st.execute("INSERT INTO public.test_dedup_gate VALUES (false)");
            st.execute("""
                CREATE OR REPLACE FUNCTION public.test_dedup_pause() RETURNS trigger AS $$
                DECLARE was_armed boolean;
                BEGIN
                    UPDATE public.test_dedup_gate SET armed = false WHERE armed RETURNING true INTO was_armed;
                    IF was_armed THEN
                        PERFORM pg_advisory_lock(99887766);
                        PERFORM pg_advisory_unlock(99887766);
                    END IF;
                    RETURN NULL;
                END;
                $$ LANGUAGE plpgsql
                """);
            st.execute("""
                CREATE TRIGGER test_dedup_pause_trg
                AFTER INSERT ON varde.run_queue
                FOR EACH STATEMENT EXECUTE FUNCTION public.test_dedup_pause()
                """);
        }
        try (Varde varde = producer("dedup-race", topic);
             var pool = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            varde.start();

            // 1) Single-key dedup race: PUSH_DEDUP hits ON CONFLICT, trigger pauses before DEDUP_RESOLVE,
            //    conflicting task deletes, DEDUP_RESOLVE sees task_id = 0, retry inserts cleanly.
            long originalSingle = varde.push(TaskDraft.builderInternal(topic, STRING, "k1")
                .payload("first").dedupKey("race-single").build()).taskId();
            PushResult retriedSingle = runWithMidPipelineDelete(pool, gateLock, "race-single", () ->
                varde.push(TaskDraft.builderInternal(topic, STRING, "k1")
                    .payload("second").dedupKey("race-single").build()));
            assertThat(retriedSingle.taskId()).isPositive().isNotEqualTo(originalSingle);
            assertThat(retriedSingle.status()).isEqualTo(PushResult.Status.ENQUEUED);

            // 2) Mixed multi-key pushAll: key A inserts on attempt 1, key B hits the race and retries cleanly.
            long originalBatchB = varde.push(TaskDraft.builderInternal(topic, STRING, "kb")
                .payload("first-b").dedupKey("race-batch-b").build()).taskId();
            List<PushResult> batchResults = runWithMidPipelineDelete(pool, gateLock, "race-batch-b", () ->
                varde.pushAll(List.of(
                    TaskDraft.builderInternal(topic, STRING, "ka").payload("fresh-a").dedupKey("race-batch-a").build(),
                    TaskDraft.builderInternal(topic, STRING, "kb").payload("second-b").dedupKey("race-batch-b").build()
                )));
            assertThat(batchResults).hasSize(2);
            assertThat(batchResults.get(0).taskId()).isPositive();
            assertThat(batchResults.get(0).status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(batchResults.get(1).taskId()).isPositive().isNotEqualTo(originalBatchB);
            assertThat(batchResults.get(1).status()).isEqualTo(PushResult.Status.ENQUEUED);
            assertThat(waiting(topic, "ka")).containsExactly("fresh-a");
            assertThat(waiting(topic, "kb")).containsExactly("second-b");

            // 3) Multi-key dedup pushAll stays atomic in one transaction: if attempt 2 fails, key A is rolled back too.
            java.util.concurrent.atomic.AtomicInteger dedupCalls = new java.util.concurrent.atomic.AtomicInteger();
            JdbcProbe failOnRetry = new JdbcProbe();
            failOnRetry.before = sql -> {
                if (sql.contains("current_setting('varde.pushed')") && dedupCalls.incrementAndGet() == 2) {
                    throw new SQLException("injected retry failure", "40001");
                }
            };
            try (Varde atomicPusher = Varde.builder(failOnRetry.wrap(ds)).nodeName("dedup-atomic")
                .migrateSchema(false).listenNotifications(false).producerOnly()
                .internalTopic(InternalTopic.producerOnly(topic, STRING, TopicOptions.builder().replaceable(true).build()))
                .build()) {
                atomicPusher.start();
                atomicPusher.push(TaskDraft.builderInternal(topic, STRING, "kb2")
                    .payload("orig-b2").dedupKey("race-atomic-b").build());
                dedupCalls.set(0);
                assertThatThrownBy(() -> runWithMidPipelineDelete(pool, gateLock, "race-atomic-b", () ->
                    atomicPusher.pushAll(List.of(
                        TaskDraft.builderInternal(topic, STRING, "ka2").payload("fresh-a2").dedupKey("race-atomic-a").build(),
                        TaskDraft.builderInternal(topic, STRING, "kb2").payload("retry-b2").dedupKey("race-atomic-b").build()
                    )))).isInstanceOf(RuntimeException.class);
                assertThat(waiting(topic, "ka2")).as("attempt 1 insert must roll back with the failed batch").isEmpty();
            }
        } finally {
            try (Connection cleanup = ds.getConnection(); Statement st = cleanup.createStatement()) {
                st.execute("DROP TRIGGER IF EXISTS test_dedup_pause_trg ON varde.run_queue");
                st.execute("DROP FUNCTION IF EXISTS public.test_dedup_pause()");
                st.execute("DROP TABLE IF EXISTS public.test_dedup_gate");
            }
        }
    }

    private static <R> R runWithMidPipelineDelete(
        java.util.concurrent.ExecutorService pool, long gateLock, String dedupKeyToDelete, java.util.concurrent.Callable<R> push
    ) throws Exception {
        try (Connection blocker = ds.getConnection(); Statement st = blocker.createStatement()) {
            st.execute("SELECT pg_advisory_lock(" + gateLock + ")");
            try {
                st.executeUpdate("UPDATE public.test_dedup_gate SET armed = true");
                var future = pool.submit(push);
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (System.nanoTime() < deadline && query(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = " + gateLock + " AND NOT granted") == 0) {
                    Thread.onSpinWait();
                }
                assertThat(query(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = " + gateLock + " AND NOT granted"))
                    .as("pusher paused inside AFTER INSERT trigger between PUSH_DEDUP and DEDUP_RESOLVE")
                    .isGreaterThanOrEqualTo(1L);
                try (Connection deleter = ds.getConnection();
                     var ps = deleter.prepareStatement("DELETE FROM varde.run_queue WHERE dedup_key = ?")) {
                    ps.setString(1, dedupKeyToDelete);
                    assertThat(ps.executeUpdate()).isEqualTo(1);
                }
                st.execute("SELECT pg_advisory_unlock(" + gateLock + ")");
                return future.get(10, java.util.concurrent.TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException e) {
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                throw e;
            } finally {
                st.execute("SELECT pg_advisory_unlock_all()");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "identifier", "dedupKey" })
    void nulCharactersAreRefusedBeforeReachingPostgres(String field) {
        try (Varde varde = producer("nul-" + field.toLowerCase(java.util.Locale.ROOT), "nul")) {
            varde.start();
            TaskDraft<String> bad = field.equals("identifier")
                ? draft("nul", "a\0b", "v")
                : TaskDraft.builderInternal("nul", STRING, "k").payload("v").dedupKey("a\0b").build();
            assertThatIllegalArgumentException().isThrownBy(() -> varde.push(bad)).withMessageContaining(field);
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static Varde producer(String node, String topic) {
        return Varde.builder(ds).nodeName(node).migrateSchema(false).listenNotifications(false).producerOnly()
            .internalTopic(InternalTopic.producerOnly(
                topic, STRING, TopicOptions.builder().ordering(Ordering.FIFO).replaceable(true).build()))
            .build();
    }

    private static TaskDraft<String> draft(String topic, String identifier, String payload) {
        return TaskDraft.ofInternal(topic, STRING, identifier, payload);
    }

    private static VardeEngine engine(Varde varde) {
        return (VardeEngine) varde;
    }

    /** Payloads of the key's tasks in the order they will run. */
    private static List<String> waiting(String topic, String identifier) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(
            "SELECT q.payload FROM varde.run_queue q JOIN varde.topic t ON t.id = q.topic_id WHERE t.name = '" + topic
                + "' AND q.identifier = '" + identifier + "' ORDER BY q.task_id")) {
            while (rs.next()) {
                out.add(text(rs.getBytes(1)));
            }
        }
        return out;
    }

    private static String payloadOf(long taskId) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT payload FROM varde.run_queue WHERE task_id = " + taskId)) {
            assertThat(rs.next()).isTrue();
            return text(rs.getBytes(1));
        }
    }

    private static String text(byte[] payload) {
        return new String(payload, StandardCharsets.UTF_8).replace("\"", "");
    }

    private static long query(String sql) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
