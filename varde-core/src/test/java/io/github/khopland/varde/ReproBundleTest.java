package io.github.khopland.varde;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ReproBundleTest {

    @Test
    void jsonRoundTripPreservesAllTypes() {
        String raw = """
            {"str":"hello \\"world\\"\\nline2","num":42,"dec":-3.14e2,"ok":true,"no":false,"nil":null,"arr":[1,"a",{"k":"v"}]}
            """;
        ReproJson.Value parsed = ReproJson.parse(raw);
        String pretty = ReproJson.writePretty(parsed);
        assertThat(ReproJson.parse(pretty)).isEqualTo(parsed);
    }

    @Test
    void defaultRedactorScrubsSensitiveHeadersAndJsonFieldsPreservingTypes() {
        List<String> paths = new ArrayList<>();
        ReproRedactor redactor = ReproRedactor.defaults();

        Map<String, String> headers = redactor.redactHeaders("$.task.headers", Map.of(
            "Authorization", "Bearer secret-token",
            "X-Trace-Id", "trace-123",
            "Cookie", "session=abc"
        ), paths);
        assertThat(headers).containsEntry("Authorization", "[REDACTED]")
            .containsEntry("Cookie", "[REDACTED]")
            .containsEntry("X-Trace-Id", "trace-123");

        ReproJson.Value payload = ReproJson.parse("""
            {
              "orderId": "ord-42",
              "customer": {
                "email": "alice@example.com",
                "phone": "+47 999 88 777",
                "age": 31
              },
              "payment": {
                "cardNumber": "4111-1111-1111-1111",
                "cvv": 123,
                "amount": 500
              },
              "note": "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"
            }
            """);
        ReproJson.Obj scrubbed = redactor.redactValue("$.task.payload", payload, paths).asObj();
        assertThat(scrubbed.requireString("orderId")).isEqualTo("ord-42");
        assertThat(scrubbed.objOrNull("customer").requireString("email")).isEqualTo("[REDACTED]");
        assertThat(scrubbed.objOrNull("customer").requireString("phone")).isEqualTo("[REDACTED]");
        assertThat(scrubbed.objOrNull("customer").requireInt("age")).isEqualTo(31);
        assertThat(scrubbed.objOrNull("payment").requireString("cardNumber")).isEqualTo("[REDACTED]");
        assertThat(scrubbed.objOrNull("payment").requireInt("cvv")).isEqualTo(0);
        assertThat(scrubbed.objOrNull("payment").requireInt("amount")).isEqualTo(500);
        assertThat(scrubbed.requireString("note")).isEqualTo("[REDACTED]");
        assertThat(paths).contains(
            "$.task.headers.Authorization",
            "$.task.headers.Cookie",
            "$.task.payload.customer.email",
            "$.task.payload.customer.phone",
            "$.task.payload.payment.cardNumber",
            "$.task.payload.payment.cvv",
            "$.task.payload.note"
        );
    }

    @Test
    void pseudonymizingRedactorMapsEqualValuesDeterministically() {
        ReproRedactor redactor = ReproRedactor.builder().profile("pseudo").pseudonymize("test-salt").build();
        List<String> paths = new ArrayList<>();
        ReproJson.Obj v1 = redactor.redactValue("$", ReproJson.parse("{\"email\":\"alice@example.com\"}"), paths).asObj();
        ReproJson.Obj v2 = redactor.redactValue("$", ReproJson.parse("{\"email\":\"alice@example.com\"}"), paths).asObj();
        ReproJson.Obj v3 = redactor.redactValue("$", ReproJson.parse("{\"email\":\"bob@example.com\"}"), paths).asObj();

        String m1 = v1.requireString("email");
        assertThat(m1).startsWith("redacted-").hasSize("redacted-".length() + 8);
        assertThat(v2.requireString("email")).isEqualTo(m1);
        assertThat(v3.requireString("email")).isNotEqualTo(m1);
    }

    @Test
    void binaryPayloadsAreRedactedByDefaultAndIncludedWhenOptedIn() {
        byte[] bin = new byte[] { 1, 2, 3, 4 };
        List<String> paths = new ArrayList<>();
        ReproBundle.StoredValue stripped = ReproBundle.StoredValue.fromBytes(
            null, "bin", bin, "$.task.payload", ReproOptions.defaults(), paths);
        assertThat(stripped.redacted()).isTrue();
        assertThat(stripped.toBytes()).isNull();
        assertThat(paths).contains("$.task.payload");

        ReproBundle.StoredValue kept = ReproBundle.StoredValue.fromBytes(
            null, "bin", bin, "$.task.payload", ReproOptions.unredacted(), new ArrayList<>());
        assertThat(kept.redacted()).isFalse();
        assertThat(kept.toBytes()).containsExactly(1, 2, 3, 4);
    }

    @Test
    void taskAndWorkflowBundlesRoundTripThroughJson() {
        Instant now = Instant.parse("2026-12-26T10:15:30Z");
        ReproBundle.StoredValue payload = ReproBundle.StoredValue.fromBytes(
            "com.acme.Order", "json", "{\"id\":42}".getBytes(StandardCharsets.UTF_8),
            "$.task.payload", ReproOptions.unredacted(), new ArrayList<>());
        ReproBundle taskBundle = new ReproBundle(
            ReproBundle.CURRENT_VERSION, ReproBundle.Kind.TASK, now, now.minusSeconds(1),
            new ReproBundle.RedactionInfo("none", List.of()),
            new ReproBundle.TaskData(
                4711L, "orders", "order-42", "dead_letter", 10, 3, 3,
                now.minusSeconds(60), null, null, now.minusSeconds(5), 100L, 100L, null,
                "boom", payload, Map.of("trace", "abc"), Map.of("cursor", "p2"),
                List.of(new VardeAdmin.AttemptError(3, now.minusSeconds(5), "node-1", VardeAdmin.AttemptKind.DEAD_LETTER, "boom", "trace")),
                List.of()
            ),
            null
        );
        String json = taskBundle.toJson();
        assertThat(ReproBundle.fromJson(json)).isEqualTo(taskBundle);
        assertThat(taskBundle.suggestedFileName()).isEqualTo("orders-4711.varde-repro.json");

        UUID runId = UUID.fromString("0195a3f2-0000-7000-8000-000000000001");
        ReproBundle workflowBundle = new ReproBundle(
            ReproBundle.CURRENT_VERSION, ReproBundle.Kind.WORKFLOW, now, now,
            new ReproBundle.RedactionInfo("default", List.of("$.workflow.input.email")),
            null,
            new ReproBundle.WorkflowData(
                runId, "order-flow", "order-42", "STUCK", 4L, 0, 2, null, null, null,
                now.minusSeconds(30), now.minusSeconds(2), false, null,
                new ReproBundle.ErrorData("java.lang.IllegalStateException", "bad state", "stack"),
                payload, null,
                List.of(new ReproBundle.JournalEntryData("load", "STEP", "OK", now.minusSeconds(20), 12, "@Orders.java:10", null, payload)),
                List.of(), Map.of("tenant-id", "acme")
            )
        );
        assertThat(ReproBundle.fromJson(workflowBundle.toJson())).isEqualTo(workflowBundle);
        assertThat(workflowBundle.suggestedFileName()).isEqualTo("order-flow-order-42.varde-repro.json");

        assertThatThrownBy(() -> ReproBundle.fromJson("{\"format\":\"other\",\"version\":1}"))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
