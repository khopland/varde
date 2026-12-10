package io.github.khopland.varde.crypto;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class VardeCryptoTest {

    record TaxPayload(String fnr, String fullName, int amountNok) {}

    private static final TopicRef<TaxPayload> TAX_TOPIC = TopicRef.of("tax-pii", TaxPayload.class);
    private static final TopicRef<String> FAIL_TOPIC = TopicRef.of("pii-fail", String.class);
    private static final byte[] HMAC_SECRET = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);

    @Test
    void envelopeEncryptsPayloadHeadersIdentifierScrubsErrorsAndSupportsCryptoShredding() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            PostgresKeyStore keyStore = new PostgresKeyStore(db.dataSource(), HMAC_SECRET);
            PostgresKeyStore.migrate(db.dataSource());

            PayloadCodecs codecs = PayloadCodecs.chain(List.of(
                new JacksonPayloadCodecs(JsonMapper.builder().build()),
                PayloadCodecs.builtIn()
            ));
            VardeCrypto crypto = new VardeCrypto(keyStore, codecs);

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
                    // Handler throws exception containing raw PII -> must be scrubbed before Postgres!
                    return Decision.deadLetter(new IllegalArgumentException("Invalid fnr 11223344556 for Ola Nordmann"));
                }))
                .build();

            varde.start();
            try {
                // 1) Push 6 SINGULAR tasks for the same PII fnr -> zero plaintext PII in Postgres, zero overlap
                for (int i = 0; i < 6; i++) {
                    varde.push(crypto.encryptDraft(
                        TAX_TOPIC,
                        "subj-ola",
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
                assertThat(received.getFirst().rawIdentifier()).isEqualTo("11223344556");
                assertThat(received.getFirst().payload().fullName()).isEqualTo("Ola Nordmann");
                assertThat(received.getFirst().sensitiveHeaders()).containsEntry("email", "ola.nordmann@example.no");

                // Verify ZERO plaintext PII exists anywhere in varde.task_body
                try (Connection conn = db.dataSource().getConnection();
                     Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT identifier, encode(payload, 'escape'), headers::text FROM varde.task_body")) {
                    int rows = 0;
                    while (rs.next()) {
                        rows++;
                        assertThat(rs.getString(1)).startsWith("tok:").doesNotContain("11223344556");
                        assertThat(rs.getString(2)).doesNotContain("Ola Nordmann").doesNotContain("11223344556").doesNotContain("example.no");
                        assertThat(rs.getString(3)).doesNotContain("example.no");
                    }
                    assertThat(rows).isEqualTo(6);
                }

                // 2) Verify PII in exception messages is scrubbed from dead_letter.last_error
                varde.push(crypto.encryptDraft(FAIL_TOPIC, "subj-ola", "11223344556", "secret", Map.of()));
                deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline && varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5).isEmpty()) {
                    Thread.sleep(20);
                }
                var dls = varde.admin().deadLetters(VardeCrypto.wireTopic(FAIL_TOPIC), 5);
                assertThat(dls).hasSize(1);
                assertThat(dls.getFirst().lastError())
                    .contains("IllegalArgumentException")
                    .doesNotContain("11223344556")
                    .doesNotContain("Ola Nordmann");

                // 3) GDPR crypto-shredding: enqueue delayed task, shred key before it runs -> auto-cancelled!
                varde.push(crypto.encryptDraft(
                    TAX_TOPIC,
                    "subj-kari",
                    "99887766554",
                    new TaxPayload("99887766554", "Kari Nordmann", 500),
                    Map.of("email", "kari@example.no"),
                    io.github.khopland.varde.Insertion.APPEND,
                    Duration.ofMillis(120)
                ));
                keyStore.shred("subj-kari");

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
}
