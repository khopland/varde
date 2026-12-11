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
import io.github.khopland.varde.steps.Pipeline;
import io.github.khopland.varde.steps.TaskKey;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeCryptoTest {

    record TaxPayload(String fnr, String fullName, int amountNok) {}

    private static final TopicRef<TaxPayload> TAX_TOPIC = TopicRef.of("tax-pii", TaxPayload.class);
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

            List<VardeCrypto.DecryptedTask<TaxPayload>> received = new CopyOnWriteArrayList<>();
            Set<String> activeRawIds = ConcurrentHashMap.newKeySet();
            AtomicInteger singularOverlaps = new AtomicInteger();

            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .topic(VardeCrypto.wireTopic(TAX_TOPIC), TopicOptions.builder()
                    .ordering(Ordering.SINGULAR)
                    .concurrency(4)
                    .batchSize(2)
                    .pollInterval(Duration.ofMillis(20))
                    .build(), crypto.decryptingHandler(TAX_TOPIC, task -> {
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
                    return Decision.deadLetter(new IllegalArgumentException("Invalid fnr 11223344556 for Ola Nordmann"));
                }))
                .build();

            varde.start();
            try {
                // 1) Push 3 tasks with v1 key, rotate subject key to v2, push 3 more tasks -> same deterministic tok: & zero overlap
                String tokBeforeRotate = crypto.tokenizeIdentifier("subj-ola-11223344556", "11223344556");
                for (int i = 0; i < 3; i++) {
                    varde.push(crypto.encryptDraft(
                        TAX_TOPIC,
                        "subj-ola-11223344556",
                        "11223344556",
                        new TaxPayload("11223344556", "Ola Nordmann", 1000 + i),
                        Map.of("email", "ola.nordmann@example.no")
                    ));
                }
                KeyProvider.SubjectKey rotated = keyStore.rotate("subj-ola-11223344556");
                assertThat(rotated.keyVersion()).isEqualTo(2);
                assertThat(crypto.tokenizeIdentifier("subj-ola-11223344556", "11223344556")).isEqualTo(tokBeforeRotate);

                for (int i = 3; i < 6; i++) {
                    varde.push(crypto.encryptDraft(
                        TAX_TOPIC,
                        "subj-ola-11223344556",
                        "11223344556",
                        new TaxPayload("11223344556", "Ola Nordmann", 1000 + i),
                        Map.of("email", "ola.nordmann@example.no")
                    ));
                }

                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && received.size() < 6) {
                    Thread.sleep(20);
                }
                assertThat(received).hasSize(6);
                assertThat(singularOverlaps.get()).isZero();
                assertThat(received.getFirst().subjectId()).isEqualTo("subj-ola-11223344556");
                assertThat(received.getFirst().rawIdentifier()).isEqualTo("11223344556");
                assertThat(received.getFirst().payload().fullName()).isEqualTo("Ola Nordmann");
                assertThat(received.getFirst().sensitiveHeaders()).containsEntry("email", "ola.nordmann@example.no");

                // Verify ZERO plaintext PII (including subjectId!) exists in varde.task_body OR varde.crypto_key
                try (Connection conn = db.dataSource().getConnection();
                     Statement st = conn.createStatement()) {
                    try (ResultSet rs = st.executeQuery("SELECT identifier, encode(payload, 'escape'), headers::text FROM varde.task_body")) {
                        int rows = 0;
                        while (rs.next()) {
                            rows++;
                            assertThat(rs.getString(1)).startsWith("tok:").doesNotContain("11223344556");
                            assertThat(rs.getString(2))
                                .doesNotContain("subj-ola")
                                .doesNotContain("Ola Nordmann")
                                .doesNotContain("11223344556")
                                .doesNotContain("example.no");
                            assertThat(rs.getString(3)).doesNotContain("example.no");
                        }
                        assertThat(rows).isEqualTo(6);
                    }
                    try (ResultSet rs = st.executeQuery("SELECT subject_hash, kek_id, octet_length(wrapped_key) FROM varde.crypto_key")) {
                        int keys = 0;
                        while (rs.next()) {
                            keys++;
                            assertThat(rs.getString(1)).doesNotContain("subj-ola").doesNotContain("11223344556");
                            assertThat(rs.getString(2)).isEqualTo("kek-2");
                            // Wrapped 32-byte DEK = 12B IV + 32B CT + 16B GCM tag = 60 bytes
                            assertThat(rs.getInt(3)).isEqualTo(60);
                        }
                        assertThat(keys).isEqualTo(2);
                    }
                }

                // 2) Verify PII in both Exception and AssertionError messages is scrubbed from dead_letter.last_error
                varde.push(crypto.encryptDraft(FAIL_TOPIC, "subj-ola-11223344556", "11223344556", "secret", Map.of()));
                varde.push(crypto.encryptDraft(FAIL_TOPIC, "subj-ola-11223344556", "11223344556", "assertion-err", Map.of()));
                // Also verify M-1: malformed JSON payload decode failure scrubs offending PII value!
                TopicRef<String> rawStringTopic = TopicRef.of(TAX_TOPIC.name(), String.class);
                varde.push(crypto.encryptDraft(
                    rawStringTopic,
                    "subj-ola-11223344556",
                    "decode-err-id",
                    "not-json-ola@secret.no",
                    Map.of()
                ));

                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline
                    && (varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5).size() < 2
                        || varde.admin().deadLetters(VardeCrypto.wireTopic(TAX_TOPIC), 5).isEmpty())) {
                    Thread.sleep(20);
                }
                var failDls = varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5);
                assertThat(failDls).hasSize(2);
                for (var dl : failDls) {
                    assertThat(dl.lastError())
                        .doesNotContain("11223344556")
                        .doesNotContain("Ola Nordmann");
                    // Per-attempt history is fed from the same scrubbed error, so it never holds PII either
                    var attempts = varde.admin().attemptErrors(dl.taskId());
                    assertThat(attempts).isNotEmpty();
                    for (var attempt : attempts) {
                        assertThat(attempt.error())
                            .doesNotContain("11223344556")
                            .doesNotContain("Ola Nordmann");
                    }
                }
                var taxDls = varde.admin().deadLetters(VardeCrypto.wireTopic(TAX_TOPIC), 5);
                assertThat(taxDls).hasSize(1);
                assertThat(taxDls.getFirst().lastError()).doesNotContain("ola@secret.no");

                // 3) GDPR crypto-shredding: pause topic, enqueue task, shred key, resume -> auto-cancelled AND tokenization key destroyed!
                varde.admin().pause(VardeCrypto.wireTopic(TAX_TOPIC));
                varde.push(crypto.encryptDraft(
                    TAX_TOPIC,
                    "subj-kari",
                    "99887766554",
                    new TaxPayload("99887766554", "Kari Nordmann", 500),
                    Map.of("email", "kari@example.no"),
                    io.github.khopland.varde.Insertion.APPEND,
                    Duration.ZERO
                ));
                keyStore.shred("subj-kari");
                varde.admin().resume(VardeCrypto.wireTopic(TAX_TOPIC));

                assertThatThrownBy(() -> crypto.tokenizeIdentifier("subj-kari", "99887766554"))
                    .isInstanceOf(SubjectShreddedException.class);

                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                boolean sawCancelled = false;
                while (System.nanoTime() < deadline && !sawCancelled) {
                    var outcomes = varde.admin().recentOutcomes(VardeCrypto.wireTopic(TAX_TOPIC), 20);
                    sawCancelled = outcomes.stream().anyMatch(o -> o.outcome() == VardeAdmin.Outcome.CANCELLED);
                    if (!sawCancelled) {
                        Thread.sleep(25);
                    }
                }
                assertThat(sawCancelled).isTrue();
                assertThat(received).noneMatch(t -> "subj-kari".equals(t.subjectId()));
            } finally {
                varde.close();
            }
        }
    }

    @Test
    void batchHandlerRunsAPlaintextPipelineOnAnEncryptedTopicAndDecidesTasksItCannotOpen() throws Exception {
        TopicRef<TaxPayload> taxBatch = TopicRef.of("tax-batch", TaxPayload.class);
        TaskKey<String> subject = TaskKey.of("subject");
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK_1), SUBJECT_HASH_KEY);
            PostgresKeyStore.migrate(db.dataSource());
            VardeCrypto crypto = new VardeCrypto(keyStore, new JacksonPayloadCodecs(JsonMapper.builder().build()));

            List<String> seen = new CopyOnWriteArrayList<>();
            List<Integer> batchSizes = new CopyOnWriteArrayList<>();
            // Written against the logical payload type, exactly as it would be for a plaintext topic.
            Pipeline<TaxPayload> pipeline = Pipeline.<TaxPayload>builder()
                .withBatch((tasks, supplement) -> {
                    batchSizes.add(tasks.size());
                    return Map.of();
                })
                .provideEach(subject, task -> VardeCrypto.decrypted(task).subjectId())
                .requireEach(subject, (task, subjectId) -> {
                    TaxPayload payload = Objects.requireNonNull(task.payload());
                    if (payload.amountNok() < 0) {
                        throw new IllegalStateException("Negative amount for " + payload.fnr() + " " + payload.fullName());
                    }
                    if (payload.amountNok() == 0) {
                        return Decision.deadLetter(new IllegalArgumentException("Invalid fnr " + payload.fnr()));
                    }
                    VardeCrypto.DecryptedTask<TaxPayload> decrypted = VardeCrypto.decrypted(task);
                    assertThat(task.identifier()).startsWith("tok:");
                    seen.add(subjectId + "|" + decrypted.rawIdentifier() + "|" + payload.amountNok()
                        + "|" + decrypted.sensitiveHeaders().get("email"));
                    return Decision.success();
                })
                .build();

            Varde varde = Varde.builder(db.dataSource())
                .migrateSchema(false)
                .managePartitions(false)
                .heartbeatInterval(Duration.ofMillis(100))
                .nodeLease(Duration.ofSeconds(2))
                .topicBatch(VardeCrypto.wireTopic(taxBatch), TopicOptions.builder()
                    .retryPolicy(RetryPolicy.none())
                    .concurrency(1)
                    .batchSize(16)
                    .pollInterval(Duration.ofMillis(20))
                    .build(), crypto.decryptingBatchHandler(taxBatch, pipeline))
                .build();

            // Everything is queued before the node starts so it arrives as one batch.
            for (int amount : new int[] {100, 101, 102, 0, -1}) {
                varde.push(crypto.encryptDraft(taxBatch, "subj-ola", "11223344556",
                    new TaxPayload("11223344556", "Ola Nordmann", amount), Map.of("email", "ola@example.no")));
            }
            varde.push(crypto.encryptDraft(taxBatch, "subj-kari", "99887766554",
                new TaxPayload("99887766554", "Kari Nordmann", 7), Map.of()));
            keyStore.shred("subj-kari");
            varde.push(TaskDraft.of(VardeCrypto.wireTopic(taxBatch), "tok:forged", new byte[] {1, 2, 3}));

            varde.start();
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline
                    && (varde.admin().deadLetters(VardeCrypto.wireTopic(taxBatch), 10).size() < 3
                        || varde.admin().recentOutcomes(VardeCrypto.wireTopic(taxBatch), 10).size() < 4)) {
                    Thread.sleep(20);
                }

                assertThat(batchSizes).containsExactly(5);
                assertThat(seen).containsExactlyInAnyOrder(
                    "subj-ola|11223344556|100|ola@example.no",
                    "subj-ola|11223344556|101|ola@example.no",
                    "subj-ola|11223344556|102|ola@example.no");
                assertThat(varde.admin().recentOutcomes(VardeCrypto.wireTopic(taxBatch), 10))
                    .extracting(VardeAdmin.CompletedTask::outcome)
                    .containsExactlyInAnyOrder(
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.SUCCEEDED,
                        VardeAdmin.Outcome.CANCELLED);
                var deadLetters = varde.admin().deadLetters(VardeCrypto.wireTopic(taxBatch), 10);
                assertThat(deadLetters).hasSize(3);
                for (var dl : deadLetters) {
                    assertThat(dl.lastError())
                        .isNotBlank()
                        .doesNotContain("11223344556")
                        .doesNotContain("Nordmann");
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
        TopicRef<String> filteredTopic = TopicRef.of("tax-filtered", String.class);
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), KeyWrapper.aesGcm(KEK_1), SUBJECT_HASH_KEY);
            PostgresKeyStore.migrate(db.dataSource());
            VardeCrypto crypto = new VardeCrypto(keyStore, PayloadCodecs.builtIn());

            // 1) Decision.filtered reason is redacted so PII never reaches task_outcome.last_error,
            //    and DecryptedView.reportProgress omits free-form messages.
            var singleHandler = crypto.decryptingHandler(filteredTopic, task ->
                Decision.filtered("Customer 11223344556 Ola Nordmann inactive"));
            TaskDraft<byte[]> draft = crypto.encryptDraft(filteredTopic, "subj-1", "11223344556", "hello", Map.of());
            TestTask<byte[]> wire = TestTask.of(VardeCrypto.wireTopic(filteredTopic), draft.identifier(), draft.payload());
            Decision filteredDecision = singleHandler.handle(wire);
            assertThat(filteredDecision).isInstanceOfSatisfying(Decision.Filtered.class, f ->
                assertThat(f.reason()).isEqualTo("Redacted"));

            var batchProgressAndFilter = crypto.decryptingBatchHandler(filteredTopic, batch -> {
                batch.getFirst().reportProgress(50, "Processing Ola Nordmann 11223344556");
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
                throw new IllegalStateException("Ola Nordmann 11223344556");
            }).handle(wire);
            assertThat(scrubbedByDefault).isInstanceOfSatisfying(Decision.Retry.class, r -> {
                assertThat(r.cause()).isInstanceOf(VardeCrypto.RedactedException.class);
                assertThat(r.cause().getMessage()).doesNotContain("11223344556");
            });
        }
    }
}
