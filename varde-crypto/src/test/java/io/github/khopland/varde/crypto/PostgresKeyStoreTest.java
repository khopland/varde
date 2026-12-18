package io.github.khopland.varde.crypto;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.TestTask;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PostgresKeyStoreTest {

    @VardeName("key-store-notices")
    interface NoticeTopic extends EncryptedTopicSpec<String> {}

    private static final byte[] KEK = "kek-1-0123456789abcdef0123456789".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SUBJECT_HASH_KEY = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);

    private static EmbeddedVardePostgres.TestDatabase db;

    @BeforeAll
    static void createDatabase() {
        db = EmbeddedVardePostgres.createDatabase();
        PostgresKeyStore.migrate(db.dataSource());
    }

    @AfterAll
    static void dropDatabase() {
        db.close();
    }

    @Test
    void aSubjectShreddedWhileItsFirstKeyIsCreatedIsNeverLeftWithALiveKey() throws Exception {
        PostgresKeyStore keys = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK), SUBJECT_HASH_KEY);
        String hash = keys.subjectHash("shred-race");

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
             Connection shredding = db.dataSource().getConnection()) {
            // What shred() does, held open just before its commit.
            shredding.setAutoCommit(false);
            execute(shredding, "SELECT pg_advisory_xact_lock(1003, hashtext(?))", hash);
            execute(shredding, "INSERT INTO varde.crypto_key (subject_hash, key_version, shredded_at) VALUES (?, 0, now())", hash);

            Future<KeyProvider.SubjectKey> creating = executor.submit(() -> keys.activeKeyFor("shred-race"));
            awaitDoneOrBlocked(creating);
            shredding.commit();
            shredding.setAutoCommit(true);

            assertThatThrownBy(creating::get).hasCauseInstanceOf(SubjectShreddedException.class);
        }
        assertThat(liveKeys(hash)).isZero();
        assertThatThrownBy(() -> keys.activeKeyFor("shred-race")).isInstanceOf(SubjectShreddedException.class);
        assertThatThrownBy(() -> keys.keyForHash(hash, 1)).isInstanceOf(SubjectShreddedException.class);
        assertThatThrownBy(() -> keys.rotate("shred-race")).isInstanceOf(SubjectShreddedException.class);
    }

    @Test
    void rotatingASubjectWhileItsFirstKeyIsCreatedDoesNotCollide() throws Exception {
        CountDownLatch rotating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountingWrapper wrapper = new CountingWrapper() {
            @Override
            public byte[] wrap(String kekId, String subjectHash, int keyVersion, byte[] plainDek) {
                if (wraps.get() == 0) {
                    rotating.countDown();
                    awaitLatch(release);
                }
                return super.wrap(kekId, subjectHash, keyVersion, plainDek);
            }
        };
        PostgresKeyStore keys = new PostgresKeyStore(db.dataSource(), wrapper, SUBJECT_HASH_KEY);
        PostgresKeyStore other = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK), SUBJECT_HASH_KEY);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<KeyProvider.SubjectKey> rotate = executor.submit(() -> keys.rotate("rotate-race"));
            awaitLatch(rotating);
            Future<KeyProvider.SubjectKey> active = executor.submit(() -> other.activeKeyFor("rotate-race"));
            awaitDoneOrBlocked(active);
            release.countDown();

            assertThat(rotate.get(10, TimeUnit.SECONDS).keyVersion()).isEqualTo(1);
            assertThat(active.get(10, TimeUnit.SECONDS).aesKey()).isEqualTo(rotate.get().aesKey());
        }
    }

    @Test
    void concurrentFirstUsersOfASubjectAgreeOnOneKey() throws Exception {
        CountingWrapper wrapper = new CountingWrapper();
        PostgresKeyStore keys = new PostgresKeyStore(db.dataSource(), wrapper, SUBJECT_HASH_KEY);
        int callers = 8;
        CyclicBarrier start = new CyclicBarrier(callers);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<KeyProvider.SubjectKey>> results = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                results.add(executor.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return keys.activeKeyFor("first-use");
                }));
            }
            byte[] expected = keys.activeKeyFor("first-use").aesKey();
            for (Future<KeyProvider.SubjectKey> result : results) {
                assertThat(result.get(10, TimeUnit.SECONDS).aesKey()).isEqualTo(expected);
            }
        }
        assertThat(wrapper.wraps).hasValue(1);
    }

    @Test
    void onlyANewKeyIsWrappedAndADraftFetchesItsKeyOnce() throws Exception {
        CountingWrapper wrapper = new CountingWrapper();
        PostgresKeyStore keys = new PostgresKeyStore(db.dataSource(), wrapper, SUBJECT_HASH_KEY);
        VardeCrypto crypto = new VardeCrypto(keys, PayloadCodecs.builtIn());

        TaskDraft<byte[]> first = crypto.encryptDraft(NoticeTopic.class, "hot", "id-1", "hello", Map.of());
        for (int i = 0; i < 20; i++) {
            crypto.encryptDraft(NoticeTopic.class, "hot", "id-1", "hello", Map.of());
        }
        assertThat(wrapper.wraps).hasValue(1);
        assertThat(wrapper.unwraps).hasValue(20);

        // After a rotation the token still comes from version 1, which is one more key to read.
        keys.rotate("hot");
        assertThat(wrapper.wraps).hasValue(2);
        wrapper.unwraps.set(0);
        TaskDraft<byte[]> rotated = crypto.encryptDraft(NoticeTopic.class, "hot", "id-1", "hello", Map.of());
        assertThat(wrapper.unwraps).hasValue(2);
        assertThat(rotated.identifier()).isEqualTo(first.identifier())
            .isEqualTo(crypto.tokenizeIdentifier("hot", "id-1"));
        assertThat(wrapper.wraps).hasValue(2);

        // Both versions still open, and a second store sees a shred at once.
        var handler = crypto.decryptingHandler(NoticeTopic.class, task -> Decision.success(task.payload()));
        assertThat(handler.handle(wire(first))).isInstanceOf(Decision.Success.class);
        assertThat(handler.handle(wire(rotated))).isInstanceOf(Decision.Success.class);
        new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK), SUBJECT_HASH_KEY).shred("hot");
        assertThat(handler.handle(wire(first))).isInstanceOf(Decision.Cancelled.class);
        assertThatThrownBy(() -> crypto.encryptDraft(NoticeTopic.class, "hot", "id-1", "hello", Map.of()))
            .isInstanceOf(SubjectShreddedException.class);
    }

    @Test
    void aTaskTheBatchHandlerLeavesOutRetriesInsteadOfSucceeding() throws Exception {
        PostgresKeyStore keys = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK), SUBJECT_HASH_KEY);
        VardeCrypto crypto = new VardeCrypto(keys, PayloadCodecs.builtIn());
        TestTask<byte[]> decided = wire(crypto.encryptDraft(NoticeTopic.class, "batch", "id-1", "a", Map.of()));
        TestTask<byte[]> omitted = wire(crypto.encryptDraft(NoticeTopic.class, "batch", "id-2", "b", Map.of())).withId(2);
        List<Task<byte[]>> batch = List.of(decided.withId(1), omitted);

        Map<Long, Decision> decisions = crypto.decryptingBatchHandler(NoticeTopic.class,
            tasks -> Map.of(1L, Decision.success())).handle(batch);

        assertThat(decisions.get(1L)).isInstanceOf(Decision.Success.class);
        assertThat(decisions.get(2L)).isInstanceOfSatisfying(Decision.Retry.class, retry ->
            assertThat(retry.cause())
                .isInstanceOf(VardeCrypto.RedactedException.class)
                .hasMessageContaining("no decision"));
    }

    private static TestTask<byte[]> wire(TaskDraft<byte[]> draft) {
        return TestTask.of(draft.identifier(), draft.payload()).withTopic(draft.topicName());
    }

    private static class CountingWrapper implements KeyWrapper {
        final AtomicInteger wraps = new AtomicInteger();
        final AtomicInteger unwraps = new AtomicInteger();
        private final KeyWrapper delegate = KeyWrapper.aesGcm(KEK);

        @Override
        public String activeKekId() {
            return delegate.activeKekId();
        }

        @Override
        public byte[] wrap(String kekId, String subjectHash, int keyVersion, byte[] plainDek) {
            wraps.incrementAndGet();
            return delegate.wrap(kekId, subjectHash, keyVersion, plainDek);
        }

        @Override
        public byte[] unwrap(String kekId, String subjectHash, int keyVersion, byte[] wrappedDek) {
            unwraps.incrementAndGet();
            return delegate.unwrap(kekId, subjectHash, keyVersion, wrappedDek);
        }
    }

    private static void execute(Connection conn, String sql, String hash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, hash);
            ps.execute();
        }
    }

    private static int liveKeys(String hash) throws SQLException {
        try (Connection conn = db.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement(
                 "SELECT count(*) FROM varde.crypto_key WHERE subject_hash = ? AND wrapped_key IS NOT NULL")) {
            ps.setString(1, hash);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    /** Waits until {@code call} has finished or is queued behind another session's advisory lock. */
    private static void awaitDoneOrBlocked(Future<?> call) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        try (Connection conn = db.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                  WHERE l.locktype = 'advisory' AND NOT l.granted AND d.datname = current_database()
                 """)) {
            while (!call.isDone()) {
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return;
                    }
                }
                assertThat(System.nanoTime()).isLessThan(deadline);
            }
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }
}
