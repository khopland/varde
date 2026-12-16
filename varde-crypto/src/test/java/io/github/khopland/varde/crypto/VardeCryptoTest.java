package io.github.khopland.varde.crypto;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.TestTask;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeCryptoTest {

    record CustomerPayload(String nationalId, String fullName, int amountCents) {}

    private static final TopicRef<CustomerPayload> CUSTOMER_TOPIC = TopicRef.of("customer-pii", CustomerPayload.class);
    private static final TopicRef<String> FAIL_TOPIC = TopicRef.of("pii-fail", String.class);
    private static final byte[] KEK_1 = "kek-1-0123456789abcdef0123456789".getBytes(StandardCharsets.UTF_8);
    private static final byte[] KEK_2 = "kek-2-fedcba9876543210fedcba9876".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SUBJECT_HASH_KEY = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);

    @Test
    void envelopeEncryptsSubjectPayloadHeadersWrapsDeksRotatesKeysScrubsDecodeAndHandlerErrorsAndShreds() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            KeyWrapper keyWrapper = KeyWrapper.aesGcm("kek-2", Map.of("kek-1", KEK_1, "kek-2", KEK_2));
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), keyWrapper, SUBJECT_HASH_KEY);
            PostgresKeyStore.migrate(db.dataSource());

            // Bare JacksonPayloadCodecs — VardeCrypto must automatically chain builtIn() for String/byte[]/Void
            VardeCrypto crypto = new VardeCrypto(keyStore, new JacksonPayloadCodecs(JsonMapper.builder().build()));

            List<VardeCrypto.DecryptedTask<CustomerPayload>> received = new CopyOnWriteArrayList<>();
            Set<String> activeRawIds = ConcurrentHashMap.newKeySet();
            AtomicInteger singularOverlaps = new AtomicInteger();

            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .topic(VardeCrypto.wireTopic(CUSTOMER_TOPIC), TopicOptions.builder()
                    .ordering(Ordering.SINGULAR)
                    .retention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
                    .concurrency(4)
                    .batchSize(2)
                    .pollInterval(Duration.ofMillis(20))
                    .build(), crypto.decryptingHandler(CUSTOMER_TOPIC, task -> {
                    if (!activeRawIds.add(task.rawIdentifier())) {
                        singularOverlaps.incrementAndGet();
                    }
                    try {
                        Thread.sleep(5);
                        received.add(task);
                    } finally {
                        activeRawIds.remove(task.rawIdentifier());
                    }
                    return Decision.success();
                }))
                .topic(VardeCrypto.wireTopic(FAIL_TOPIC), TopicOptions.builder()
                    .retryPolicy(RetryPolicy.none())
                    .concurrency(1)
                    .batchSize(1)
                    .pollInterval(Duration.ofMillis(20))
                    .build(), crypto.decryptingHandler(FAIL_TOPIC, task -> {
                    if ("assertion-err".equals(task.payload())) {
                        throw new AssertionError("Secret PII 11223344556 leaked in assertion");
                    }
                    return Decision.deadLetter(new IllegalArgumentException("Invalid national id 11223344556 for Jane Doe"));
                }))
                .build();

            varde.start();
            try {
                // 1) Push 3 tasks with v1 key, rotate subject key to v2, push 3 more tasks -> same deterministic tok: & zero overlap
                String tokBeforeRotate = crypto.tokenizeIdentifier("subj-jane-11223344556", "11223344556");
                for (int i = 0; i < 3; i++) {
                    varde.push(crypto.encryptDraft(
                        CUSTOMER_TOPIC,
                        "subj-jane-11223344556",
                        "11223344556",
                        new CustomerPayload("11223344556", "Jane Doe", 1000 + i),
                        Map.of("email", "jane.doe@example.com")
                    ));
                }
                KeyProvider.SubjectKey rotated = keyStore.rotate("subj-jane-11223344556");
                assertThat(rotated.keyVersion()).isEqualTo(2);
                assertThat(crypto.tokenizeIdentifier("subj-jane-11223344556", "11223344556")).isEqualTo(tokBeforeRotate);

                for (int i = 3; i < 6; i++) {
                    varde.push(crypto.encryptDraft(
                        CUSTOMER_TOPIC,
                        "subj-jane-11223344556",
                        "11223344556",
                        new CustomerPayload("11223344556", "Jane Doe", 1000 + i),
                        Map.of("email", "jane.doe@example.com")
                    ));
                }

                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && received.size() < 6) {
                    Thread.sleep(20);
                }
                assertThat(received).hasSize(6);
                assertThat(singularOverlaps.get()).isZero();
                assertThat(received.getFirst().subjectId()).isEqualTo("subj-jane-11223344556");
                assertThat(received.getFirst().rawIdentifier()).isEqualTo("11223344556");
                assertThat(received.getFirst().payload().fullName()).isEqualTo("Jane Doe");
                assertThat(received.getFirst().sensitiveHeaders()).containsEntry("email", "jane.doe@example.com");

                // Verify ZERO plaintext PII (including subjectId!) exists in varde.task_outcome OR varde.crypto_key
                try (Connection conn = db.dataSource().getConnection();
                     Statement st = conn.createStatement()) {
                    long outcomeDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                    int rows = 0;
                    while (System.nanoTime() < outcomeDeadline) {
                        rows = 0;
                        try (ResultSet rs = st.executeQuery("SELECT identifier, encode(payload, 'escape'), headers::text FROM varde.task_outcome")) {
                            while (rs.next()) {
                                rows++;
                                assertThat(rs.getString(1)).startsWith("tok:").doesNotContain("11223344556");
                                assertThat(rs.getString(2))
                                    .doesNotContain("subj-jane")
                                    .doesNotContain("Jane Doe")
                                    .doesNotContain("11223344556")
                                    .doesNotContain("example.com");
                                assertThat(rs.getString(3)).doesNotContain("example.com");
                            }
                        }
                        if (rows == 6) {
                            break;
                        }
                        Thread.sleep(20);
                    }
                    assertThat(rows).isEqualTo(6);
                    try (ResultSet rs = st.executeQuery("SELECT subject_hash, kek_id, octet_length(wrapped_key) FROM varde.crypto_key")) {
                        int keys = 0;
                        while (rs.next()) {
                            keys++;
                            assertThat(rs.getString(1)).doesNotContain("subj-jane").doesNotContain("11223344556");
                            assertThat(rs.getString(2)).isEqualTo("kek-2");
                            // Wrapped 32-byte DEK = 12B IV + 32B CT + 16B GCM tag = 60 bytes
                            assertThat(rs.getInt(3)).isEqualTo(60);
                        }
                        assertThat(keys).isEqualTo(2);
                    }
                }

                // 2) Verify PII in both Exception and AssertionError messages is scrubbed from dead_letter.last_error
                varde.push(crypto.encryptDraft(FAIL_TOPIC, "subj-jane-11223344556", "11223344556", "secret", Map.of()));
                varde.push(crypto.encryptDraft(FAIL_TOPIC, "subj-jane-11223344556", "11223344556", "assertion-err", Map.of()));
                // Also verify M-1: malformed JSON payload decode failure scrubs offending PII value!
                TopicRef<String> rawStringTopic = TopicRef.of(CUSTOMER_TOPIC.name(), String.class);
                varde.push(crypto.encryptDraft(
                    rawStringTopic,
                    "subj-jane-11223344556",
                    "decode-err-id",
                    "not-json-jane@secret.example",
                    Map.of()
                ));

                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline
                    && (varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5).size() < 2
                        || varde.admin().deadLetters(VardeCrypto.wireTopic(CUSTOMER_TOPIC), 5).isEmpty())) {
                    Thread.sleep(20);
                }
                var failDls = varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5);
                assertThat(failDls).hasSize(2);
                for (var dl : failDls) {
                    assertThat(dl.lastError())
                        .doesNotContain("11223344556")
                        .doesNotContain("Jane Doe");
                    // Per-attempt history is fed from the same scrubbed error, so it never holds PII either
                    var attempts = varde.admin().attemptErrors(dl.taskId());
                    assertThat(attempts).isNotEmpty();
                    for (var attempt : attempts) {
                        assertThat(attempt.error())
                            .doesNotContain("11223344556")
                            .doesNotContain("Jane Doe");
                    }
                }
                var customerDls = varde.admin().deadLetters(VardeCrypto.wireTopic(CUSTOMER_TOPIC), 5);
                assertThat(customerDls).hasSize(1);
                assertThat(customerDls.getFirst().lastError()).doesNotContain("jane@secret.example");

                // 3) GDPR crypto-shredding: pause topic, enqueue task, shred key, resume -> auto-cancelled AND tokenization key destroyed!
                varde.admin().pause(VardeCrypto.wireTopic(CUSTOMER_TOPIC));
                varde.push(crypto.encryptDraft(
                    CUSTOMER_TOPIC,
                    "subj-john",
                    "99887766554",
                    new CustomerPayload("99887766554", "John Doe", 500),
                    Map.of("email", "john@example.com"),
                    io.github.khopland.varde.Insertion.APPEND,
                    Duration.ZERO
                ));
                keyStore.shred("subj-john");
                varde.admin().resume(VardeCrypto.wireTopic(CUSTOMER_TOPIC));

                assertThatThrownBy(() -> crypto.tokenizeIdentifier("subj-john", "99887766554"))
                    .isInstanceOf(SubjectShreddedException.class);

                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                boolean sawCancelled = false;
                while (System.nanoTime() < deadline && !sawCancelled) {
                    var outcomes = varde.admin().recentOutcomes(VardeCrypto.wireTopic(CUSTOMER_TOPIC), 20);
                    sawCancelled = outcomes.stream().anyMatch(o -> o.outcome() == VardeAdmin.Outcome.CANCELLED);
                    if (!sawCancelled) {
                        Thread.sleep(25);
                    }
                }
                assertThat(sawCancelled).isTrue();
                assertThat(received).noneMatch(t -> "subj-john".equals(t.subjectId()));
            } finally {
                varde.close();
            }
        }
    }

    @Test
    void batchHandlerRunsAPlaintextBatchOnAnEncryptedTopicAndDecidesTasksItCannotOpen() throws Exception {
        TopicRef<CustomerPayload> customerBatch = TopicRef.of("customer-batch", CustomerPayload.class);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK_1), SUBJECT_HASH_KEY);
            PostgresKeyStore.migrate(db.dataSource());
            VardeCrypto crypto = new VardeCrypto(keyStore, new JacksonPayloadCodecs(JsonMapper.builder().build()));

            List<String> seen = new CopyOnWriteArrayList<>();
            List<Integer> batchSizes = new CopyOnWriteArrayList<>();
            // Written against the logical payload type, exactly as it would be for a plaintext topic.
            io.github.khopland.varde.BatchHandler<CustomerPayload> batchHandler = tasks -> {
                batchSizes.add(tasks.size());
                Map<Long, Decision> out = new java.util.LinkedHashMap<>();
                for (var task : tasks) {
                    VardeCrypto.DecryptedTask<CustomerPayload> decrypted = VardeCrypto.decrypted(task);
                    String subjectId = decrypted.subjectId();
                    CustomerPayload payload = Objects.requireNonNull(task.payload());
                    if (payload.amountCents() < 0) {
                        out.put(task.id(), Decision.deadLetter(
                            new IllegalStateException("Negative amount for " + payload.nationalId() + " " + payload.fullName())));
                    } else if (payload.amountCents() == 0) {
                        out.put(task.id(), Decision.deadLetter(
                            new IllegalArgumentException("Invalid national id " + payload.nationalId())));
                    } else {
                        assertThat(task.identifier()).startsWith("tok:");
                        seen.add(subjectId + "|" + decrypted.rawIdentifier() + "|" + payload.amountCents()
                            + "|" + decrypted.sensitiveHeaders().get("email"));
                        out.put(task.id(), Decision.success());
                    }
                }
                return out;
            };

            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .defaultRetention(io.github.khopland.varde.Retention.allOutcomes(Duration.ofDays(7)))
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .topicBatch(VardeCrypto.wireTopic(customerBatch), TopicOptions.builder()
                    .retryPolicy(RetryPolicy.none())
                    .concurrency(1)
                    .batchSize(16)
                    .pollInterval(Duration.ofMillis(20))
                    .build(), crypto.decryptingBatchHandler(customerBatch, batchHandler))
                .build();

            // Everything is queued before the node starts so it arrives as one batch.
            for (int amount : new int[] {100, 101, 102, 0, -1}) {
                varde.push(crypto.encryptDraft(customerBatch, "subj-jane", "11223344556",
                    new CustomerPayload("11223344556", "Jane Doe", amount), Map.of("email", "jane@example.com")));
            }
            varde.push(crypto.encryptDraft(customerBatch, "subj-john", "99887766554",
                new CustomerPayload("99887766554", "John Doe", 7), Map.of()));
            keyStore.shred("subj-john");
            varde.push(TaskDraft.of(VardeCrypto.wireTopic(customerBatch), "tok:forged", new byte[] {1, 2, 3}));

            varde.start();
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline
                    && (varde.admin().deadLetters(VardeCrypto.wireTopic(customerBatch), 10).size() < 3
                        || varde.admin().recentOutcomes(VardeCrypto.wireTopic(customerBatch), 10).size() < 4)) {
                    Thread.sleep(20);
                }

                assertThat(batchSizes).containsExactly(5);
                assertThat(seen).containsExactlyInAnyOrder(
                    "subj-jane|11223344556|100|jane@example.com",
                    "subj-jane|11223344556|101|jane@example.com",
                    "subj-jane|11223344556|102|jane@example.com");
                assertThat(varde.admin().recentOutcomes(VardeCrypto.wireTopic(customerBatch), 10))
                    .extracting(VardeAdmin.CompletedTask::outcome)
                    .containsExactlyInAnyOrder(
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.CANCELLED);
                var deadLetters = varde.admin().deadLetters(VardeCrypto.wireTopic(customerBatch), 10);
                assertThat(deadLetters).hasSize(3);
                for (var dl : deadLetters) {
                    assertThat(dl.lastError())
                        .isNotBlank()
                        .doesNotContain("11223344556")
                        .doesNotContain("Doe");
                }
            } finally {
                varde.close();
            }

            assertThatThrownBy(() -> VardeCrypto.decrypted(TestTask.of("plain", "x")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("decryptingBatchHandler");
        }
    }

    @Test
    void scrubsFilteredReasonsProgressMessagesNullBatchResultsAndRetriesTransientKeyErrors() throws Exception {
        TopicRef<String> filteredTopic = TopicRef.of("customer-filtered", String.class);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK_1), SUBJECT_HASH_KEY);
            PostgresKeyStore.migrate(db.dataSource());
            VardeCrypto crypto = new VardeCrypto(keyStore, PayloadCodecs.builtIn());

            // 1) Decision.filtered reason is redacted so PII never reaches task_outcome.last_error,
            //    and DecryptedView.reportProgress omits free-form messages.
            var singleHandler = crypto.decryptingHandler(filteredTopic, task ->
                Decision.filtered("Customer 11223344556 Jane Doe inactive"));
            TaskDraft<byte[]> draft = crypto.encryptDraft(filteredTopic, "subj-1", "11223344556", "hello", Map.of());
            TestTask<byte[]> wire = TestTask.of(VardeCrypto.wireTopic(filteredTopic), draft.identifier(), draft.payload());
            Decision filteredDecision = singleHandler.handle(wire);
            assertThat(filteredDecision).isInstanceOfSatisfying(Decision.Filtered.class, f ->
                assertThat(f.reason()).isEqualTo("Redacted"));

            var batchProgressAndFilter = crypto.decryptingBatchHandler(filteredTopic, batch -> {
                batch.getFirst().reportProgress(50, "Processing Jane Doe 11223344556");
                return Map.of(batch.getFirst().id(), Decision.filtered("Skip 11223344556"));
            });
            Map<Long, Decision> batchOut = batchProgressAndFilter.handle(List.of(wire));
            assertThat(batchOut.get(wire.id())).isInstanceOfSatisfying(Decision.Filtered.class, f ->
                assertThat(f.reason()).isEqualTo("Redacted"));

            // 2) BatchHandler returning null is caught, scrubbed, and preserves rejections for unreadable tasks
            TestTask<byte[]> forged = TestTask.of(VardeCrypto.wireTopic(filteredTopic), "tok:forged", new byte[] {1, 2, 3});
            var nullReturning = crypto.decryptingBatchHandler(filteredTopic, batch -> null);
            Map<Long, Decision> nullOut = nullReturning.handle(List.of(wire, forged));
            assertThat(nullOut.get(forged.id())).isInstanceOf(Decision.DeadLetter.class);
            assertThat(nullOut.get(wire.id())).isInstanceOfSatisfying(Decision.Retry.class, r ->
                assertThat(r.cause()).isInstanceOf(VardeCrypto.RedactedException.class));

            // 3) Transient KeyProvider outage retries with a scrubbed error instead of permanently dead-lettering
            AtomicInteger outage = new AtomicInteger();
            KeyProvider flakyKeys = new KeyProvider() {
                @Override
                public SubjectKey activeKeyFor(String subjectId) {
                    return keyStore.activeKeyFor(subjectId);
                }

                @Override
                public byte[] keyForHash(String subjectHash, int keyVersion) {
                    if (keyVersion == 1 && outage.getAndIncrement() % 2 == 1) {
                        // A misconfigured provider is fixed by a deploy, not by dead-lettering every task
                        throw new IllegalArgumentException("No key for " + subjectHash);
                    }
                    throw new IllegalStateException("KMS 503 timeout for " + subjectHash);
                }

                @Override
                public byte[] tokenizationKeyFor(String subjectId) {
                    return keyStore.tokenizationKeyFor(subjectId);
                }

                @Override
                public SubjectKey rotate(String subjectId) {
                    return keyStore.rotate(subjectId);
                }

                @Override
                public void shred(String subjectId) {
                    keyStore.shred(subjectId);
                }
            };
            VardeCrypto flakyCrypto = new VardeCrypto(flakyKeys, PayloadCodecs.builtIn());
            var flakyHandler = flakyCrypto.decryptingHandler(filteredTopic, t -> Decision.success());
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThat(flakyHandler.handle(wire)).isInstanceOfSatisfying(Decision.Retry.class, r -> {
                    assertThat(r.cause()).isInstanceOf(VardeCrypto.RedactedException.class);
                    assertThat(r.cause().getMessage()).doesNotContain("subj-1", "11223344556");
                });
            }
            assertThat(outage).hasValue(2);

            // 4) A custom scrubber that fails or returns null falls back to the default scrub
            VardeCrypto nullScrubber = new VardeCrypto(keyStore, PayloadCodecs.builtIn(), VardeCrypto.OnShredded.CANCEL,
                t -> null);
            Decision scrubbedByDefault = nullScrubber.decryptingHandler(filteredTopic, t -> {
                throw new IllegalStateException("Jane Doe 11223344556");
            }).handle(wire);
            assertThat(scrubbedByDefault).isInstanceOfSatisfying(Decision.Retry.class, r -> {
                assertThat(r.cause()).isInstanceOf(VardeCrypto.RedactedException.class);
                assertThat(r.cause().getMessage()).doesNotContain("11223344556");
            });
        }
    }
}
