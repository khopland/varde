package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for zero-dependency {@link TaskExport} JSON serialization, parsing, and redaction. */
class TaskExportJsonTest {

    @Test
    void roundTripsFullBundleWithTextBinaryOnceSignalsAndAttempts() {
        Instant created = Instant.parse("2026-12-29T18:00:00.123456Z");
        Instant completed = Instant.parse("2026-12-29T18:01:00Z");
        Instant scheduledFor = Instant.parse("2026-12-29T17:00:00Z");
        Instant exportedAt = Instant.parse("2026-12-29T18:05:00Z");
        byte[] binaryOnce = new byte[] {0x00, 0x01, (byte) 0xFF, (byte) 0xFE, 0x42};

        TaskExport original = TaskExport.builder(4711L, "orders", "order-42", "dead_letter", created)
            .exportedAt(exportedAt)
            .idempotencyKey("orders:4700:1735495200000000")
            .completedAt(completed)
            .scheduledFor(scheduledFor)
            .parentId(100L)
            .rootId(50L)
            .revivedFrom(4700L)
            .batchId(9L)
            .batchSummary(new BatchSummary(9L, "nightly-\"quoted\"\nline", 10, 8, 1, 1, 0, 0))
            .claims(3)
            .failures(3)
            .priority(5)
            .contentType("json")
            .payload(TaskExport.EncodedValue.ofUtf8("json", "{\"note\":\"hello\\n\\\"world\\\" \\u2603\"}"))
            .headers(Map.of("x-tenant", "acme", "Authorization", "Bearer secret-token"))
            .cursor("step-1/page-3")
            .once(Map.of(
                "charge", TaskExport.OnceResult.of(TaskExport.EncodedValue.ofUtf8("text", "ch_123")),
                "notify", TaskExport.OnceResult.NULL_RESULT,
                "digest", TaskExport.OnceResult.of(TaskExport.EncodedValue.of("bin", binaryOnce))
            ))
            .signals(Map.of(
                "paid", TaskExport.ExportedSignal.received(TaskExport.EncodedValue.ofUtf8("text", "ok")),
                "approved", TaskExport.ExportedSignal.received(null),
                "fraud", TaskExport.ExportedSignal.timedOut()
            ))
            .lastError("IllegalStateException: downstream 503")
            .errorSignature("IllegalStateException@Client.java:42")
            .attempts(List.of(
                VardeAdmin.AttemptError.builder(3, completed, VardeAdmin.AttemptKind.DEAD_LETTER)
                    .node("worker-1")
                    .error("IllegalStateException: downstream 503")
                    .trace("java.lang.IllegalStateException: downstream 503\n\tat com.example.Client.call(Client.java:42)")
                    .build()
            ))
            .build();

        String json = original.toJson();
        assertThat(json)
            .contains("\"schemaVersion\": 1")
            .contains("\"encoding\": \"utf-8\"")
            .contains("\"encoding\": \"base64\"")
            .contains("\"notify\": null");

        TaskExport parsed = TaskExport.fromJson(json);
        assertThat(parsed).isEqualTo(original);
        assertThat(parsed.once().get("digest").value().decodeBytes()).isEqualTo(binaryOnce);
        assertThat(parsed.once().get("notify").isNull()).isTrue();
    }

    @Test
    void redactionAppliesCaseInsensitiveHeadersPayloadAndTraceOptions() {
        Instant now = Instant.parse("2026-12-29T18:00:00Z");
        TaskExport original = TaskExport.builder(1L, "orders", "order-1", "dead_letter", now)
            .contentType("json")
            .payload(TaskExport.EncodedValue.ofUtf8("json", "{\"ssn\":\"123-45-6789\"}"))
            .headers(Map.of("Authorization", "Bearer top-secret", "x-tenant", "acme"))
            .once(Map.of("charge", TaskExport.OnceResult.of(TaskExport.EncodedValue.ofUtf8("text", "ch_1"))))
            .signals(Map.of("paid", TaskExport.ExportedSignal.received(TaskExport.EncodedValue.ofUtf8("text", "yes"))))
            .attempts(List.of(
                VardeAdmin.AttemptError.builder(1, now, VardeAdmin.AttemptKind.RETRY)
                    .error("boom")
                    .trace("stack trace line")
                    .build()))
            .build();

        TaskExport redacted = original.redact(ExportOptions.builder()
            .redactHeader("authorization")
            .omitPayload()
            .omitOnceResults()
            .omitSignals()
            .omitErrorTraces()
            .build());

        TaskExport roundTripped = TaskExport.fromJson(redacted.toJson());
        assertThat(roundTripped.payload()).isNull();
        assertThat(roundTripped.payloadBytes()).isNull();
        assertThat(roundTripped.headers()).containsEntry("Authorization", "[REDACTED]").containsEntry("x-tenant", "acme");
        assertThat(roundTripped.once()).isEmpty();
        assertThat(roundTripped.signals()).isEmpty();
        assertThat(roundTripped.attempts()).singleElement().satisfies(a -> {
            assertThat(a.error()).isEqualTo("boom");
            assertThat(a.trace()).isNull();
        });
        assertThat(roundTripped.redactions()).isEqualTo(new TaskExport.Redactions(
            true, false, List.of("Authorization"), true, true, true));
        assertThat(roundTripped.toJson()).doesNotContain("123-45-6789", "top-secret", "stack trace line");
    }

    @Test
    void rejectsUnsupportedSchemaVersionAndMalformedJson() {
        assertThatThrownBy(() -> TaskExport.fromJson("""
            {
              "schemaVersion": 99,
              "taskId": 1,
              "topic": "orders",
              "identifier": "id-1",
              "state": "dead_letter",
              "createdAt": "2026-12-29T18:00:00Z",
              "contentType": "text"
            }
            """))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("schemaVersion");

        assertThatThrownBy(() -> TaskExport.fromJson("{broken"))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
