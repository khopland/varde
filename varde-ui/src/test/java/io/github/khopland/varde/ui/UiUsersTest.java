package io.github.khopland.varde.ui;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskExport;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.junit.VardeExtension;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class UiUsersTest {

    private static final TypeRef<String> STRING = TypeRef.of(String.class);

    /** Reads only payloads that do not start with "bad", like a handler whose payload type has changed. */
    private static final PayloadCodec<String> STRICT = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "text";
        }

        @Override
        public byte[] encode(String payload) {
            return payload.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
            String text = new String(bytes, StandardCharsets.UTF_8);
            if (text.startsWith("bad")) {
                throw new IllegalArgumentException("cannot read " + text);
            }
            return text;
        }
    };

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .codecs(new PayloadCodecs() {
            @Override
            public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
                return null;
            }

            @Override
            public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
                return topic.equals("strict") ? STRICT : null;
            }
        })
        .internalTopic(InternalTopic.of("mail", STRING, TopicOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            _ -> Decision.deadLetter(new IllegalStateException("boom"))))
        .internalTopic(InternalTopic.of("strict", STRING, TopicOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            _ -> Decision.deadLetter(new IllegalStateException("boom")))));

    /** Takes the name of the user from a header, as behind a proxy that signs people in. */
    private VardeUiServer server() {
        return VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).users(request -> {
            String name = request.getRequestHeaders().getFirst(UiClient.USER);
            return switch (name) {
                case null -> null;
                case "anna" -> UiUser.operator(name);
                case "carl" -> new UiUser(name, true, false);
                default -> UiUser.viewer(name);
            };
        }).build();
    }

    private long push(String payload) {
        return ext.varde().push(TaskDraft.ofInternal("mail", STRING, "m-1", payload)).taskId();
    }

    @Test
    void aViewerSeesNoPayloadsAndChangesNothing() throws Exception {
        long id = push("secret");
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient viewer = new UiClient(server, "bob"); UiClient nobody = new UiClient(server)) {
                assertThat(viewer.get("/api/capabilities").body())
                    .contains("\"writable\":false", "\"payloads\":false", "\"user\":\"bob\"");
                assertThat(viewer.get("/api/tasks/" + id).body())
                    .contains("\"payloadBytes\":6", "\"payloadText\":null").doesNotContain("secret");
                assertThat(viewer.post("/api/tasks/" + id + "/cancel").statusCode()).isEqualTo(403);
                assertThat(nobody.get("/api/topics").statusCode()).isEqualTo(403);
            }
        }
        assertThat(ext.varde().admin().find(id).orElseThrow().state()).isEqualTo("ready");
    }

    @Test
    void aViewerMaySeeWhatIsWrong() throws Exception {
        long id = push("secret");
        ext.varde().admin().topic("mail").pause("the ERP is down", "kari");
        ext.advanceClock(Duration.ofMinutes(5));
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient viewer = new UiClient(server, "bob")) {
                assertThat(viewer.get("/api/diagnose").body())
                    .contains("\"problem\":\"TOPIC_PAUSED\"", "\"topic\":\"mail\"", "\"advice\":\"Resume the topic ")
                    .contains("1 task waits on \\\"mail\\\", for 5 min (task " + id + "). The topic is paused by kari: the ERP is down")
                    .doesNotContain("secret");
            }
        }
    }

    @Test
    void theHistoryTellsWhoDidWhatToATaskOrATopic() throws Exception {
        long id = push("secret");
        long other = ext.varde().push(TaskDraft.ofInternal("mail", STRING, "m-2", "secret")).taskId();
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna"); UiClient viewer = new UiClient(server, "bob")) {
                operator.post("/api/tasks/" + id + "/suspend?reason=look%20at%20it");
                operator.post("/api/topics/mail/tasks/cancel");
                operator.post("/api/topics/mail/pause");
                assertThat(viewer.post("/api/tasks/" + id + "/cancel").statusCode()).isEqualTo(403);

                assertThat(viewer.get("/api/history?task=" + id).body()).startsWith("[{").doesNotContain("secret", "PAUSE_TOPIC")
                    .contains("\"kind\":\"SUSPEND\",\"topic\":\"mail\",\"batchId\":null,\"who\":\"anna\"",
                        "\"detail\":\"look at it\",\"tasks\":1,\"taskIds\":[" + id + "]")
                    .contains("\"kind\":\"CANCEL\"", "\"tasks\":2,\"taskIds\":[" + id + "]");
                String topic = viewer.get("/api/history?topic=mail").body();
                assertThat(topic).contains("\"kind\":\"PAUSE_TOPIC\"", "\"taskIds\":[" + id + "," + other + "]");
                assertThat(viewer.get("/api/history").body()).isEqualTo(topic);
                assertThat(viewer.get("/api/history?topic=other").body()).isEqualTo("[]");
                String last = ext.varde().admin().history().latest(null, 1).getFirst().id() + "";
                assertThat(viewer.get("/api/history?limit=1&before=" + last).body()).contains("CANCEL").doesNotContain("SUSPEND", "PAUSE");
            }
        }
    }

    @Test
    void whatAnOperatorDoesIsRecordedUnderTheirName() throws Exception {
        long id = push("secret");
        ext.tester().drain("mail");
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna")) {
                assertThat(operator.get("/api/tasks/" + id).body()).contains("secret");
                assertThat(operator.post("/api/dead-letters/" + id + "/discard?reason=duplicate").body())
                    .isEqualTo("{\"discarded\":1}");
                assertThat(operator.post("/api/topics/mail/pause?reason=outage").body()).isEqualTo("{\"paused\":true}");
            }
        }
        CompletedTask discarded = ext.varde().admin().topic("mail").recentOutcomes(1).getFirst();
        assertThat(discarded.discardReason()).isEqualTo("duplicate");
        assertThat(discarded.discardedBy()).isEqualTo("anna");
        TopicInfo mail =
            ext.varde().admin().cluster().topics().stream().filter(topic -> topic.name().equals("mail")).findFirst().orElseThrow();
        assertThat(mail.pausedReason()).isEqualTo("outage");
        assertThat(mail.pausedBy()).isEqualTo("anna");
    }

    @Test
    void anOperatorEditsADeadLettersPayloadAndRevivesIt() throws Exception {
        long id = push("secret");
        ext.tester().drain("mail");
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna"); UiClient blind = new UiClient(server, "carl");
                 UiClient viewer = new UiClient(server, "bob")) {
                String path = "/api/dead-letters/" + id + "/revive-with-payload?contentType=text";
                assertThat(viewer.post(path, "fixed").statusCode()).isEqualTo(403);
                assertThat(blind.post(path, "fixed").statusCode()).isEqualTo(403); // may change, but not see payloads
                HttpResponse<String> revived = operator.post(path, "fixed");
                assertThat(revived.statusCode()).isEqualTo(200);
                long newId = Long.parseLong(revived.body().replaceAll("\\D", ""));
                assertThat(operator.get("/api/tasks/" + newId).body()).contains("\"payloadText\":\"fixed\"");
                assertThat(operator.post(path, "again").statusCode()).isEqualTo(404);
            }
        }
        assertThat(ext.varde().admin().history().ofTask(id, null, 5)).anySatisfy(action -> {
            assertThat(action.kind()).isEqualTo(AdminAction.Kind.REVIVE);
            assertThat(action.who()).isEqualTo("anna");
        });
    }

    @Test
    void aDecodeCheckTellsWhichDeadLettersStillDecodeWithoutShowingPayloadsToViewers() throws Exception {
        long good = ext.varde().push(TaskDraft.ofInternal("strict", STRING, "s-1", "good")).taskId();
        long bad = ext.varde().push(TaskDraft.ofInternal("strict", STRING, "s-2", "fine")).taskId();
        ext.tester().drain("strict");
        try (var conn = ext.dataSource().getConnection();
             var st = conn.prepareStatement("UPDATE varde.task_outcome SET payload = ? WHERE task_id = ?")) {
            st.setBytes(1, "bad secret".getBytes(StandardCharsets.UTF_8)); // as if its type had changed since
            st.setLong(2, bad);
            assertThat(st.executeUpdate()).isEqualTo(1);
        }
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna"); UiClient viewer = new UiClient(server, "bob")) {
                assertThat(operator.get("/api/topics/strict/dead-letters/decode-check").body())
                    .contains("{\"taskId\":" + good + ",\"contentType\":\"text\",\"decodes\":true,\"error\":null}")
                    .contains("\"taskId\":" + bad, "\"decodes\":false", "cannot read bad secret");
                assertThat(viewer.get("/api/topics/strict/dead-letters/decode-check").body())
                    .contains("\"decodes\":false", "does not decode").doesNotContain("secret");
                assertThat(viewer.get("/api/topics/nobody/dead-letters/decode-check").statusCode()).isEqualTo(409);

                // A payload that its handler could not read is refused
                HttpResponse<String> refused =
                    operator.post("/api/dead-letters/" + good + "/revive-with-payload?contentType=text", "bad idea");
                assertThat(refused.statusCode()).isEqualTo(400);
                assertThat(refused.body()).contains("cannot read this payload");
            }
        }
        assertThat(ext.varde().admin().topic("strict").deadLetters(5)).hasSize(2);
    }

    @Test
    void theLogTellsWhoExportedATask() throws Exception {
        long id = push("secret");
        PrintStream stderr = System.err;
        ByteArrayOutputStream log = new ByteArrayOutputStream();
        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna"); UiClient viewer = new UiClient(server, "bob")) {
                System.setErr(new PrintStream(log, true, StandardCharsets.UTF_8)); // where slf4j-simple writes
                assertThat(operator.get("/api/tasks/" + id + "/export").statusCode()).isEqualTo(200);
                assertThat(viewer.get("/api/tasks/" + id + "/export").statusCode()).isEqualTo(403);
            }
        } finally {
            System.setErr(stderr);
        }
        assertThat(log.toString(StandardCharsets.UTF_8)).doesNotContain("secret")
            .contains("anna exported task " + id + ": 200", "bob exported task " + id + ": 403");
    }

    @Test
    void exportEndpointRequiresPayloadVisibilityAndSupportsRedaction() throws Exception {
        long id = ext.varde().push(TaskDraft.builderInternal("mail", STRING, "m-export")
            .payload("top-secret-body")
            .header("Authorization", "Bearer tok")
            .header("x-tenant", "acme")
            .build()).taskId();
        ext.tester().drain("mail");

        try (VardeUiServer server = server()) {
            server.start();
            try (UiClient operator = new UiClient(server, "anna");
                 UiClient blind = new UiClient(server, "carl");
                 UiClient viewer = new UiClient(server, "bob")) {
                // Users without seesPayloads cannot export repro bundles
                assertThat(viewer.get("/api/tasks/" + id + "/export").statusCode()).isEqualTo(403);
                assertThat(blind.get("/api/tasks/" + id + "/export").statusCode()).isEqualTo(403);

                // Operator gets full TaskExport JSON
                HttpResponse<String> full = operator.get("/api/tasks/" + id + "/export");
                assertThat(full.statusCode()).isEqualTo(200);
                TaskExport bundle = TaskExport.fromJson(full.body());
                assertThat(bundle.schemaVersion()).isEqualTo(TaskExport.SCHEMA_VERSION);
                assertThat(bundle.taskId()).isEqualTo(id);
                assertThat(bundle.topic()).isEqualTo("mail");
                assertThat(bundle.state()).isEqualTo("dead_letter");
                assertThat(new String(bundle.payloadBytes(), StandardCharsets.UTF_8)).isEqualTo("top-secret-body");
                assertThat(bundle.headers()).containsEntry("Authorization", "Bearer tok");

                // Redaction query parameters strip secrets
                HttpResponse<String> redacted = operator.get(
                    "/api/tasks/" + id + "/export?omitPayload=true&redactHeaders=authorization&omitTraces=true");
                assertThat(redacted.statusCode()).isEqualTo(200);
                assertThat(redacted.body()).doesNotContain("top-secret-body", "Bearer tok");
                TaskExport redactedBundle = TaskExport.fromJson(redacted.body());
                assertThat(redactedBundle.payload()).isNull();
                assertThat(redactedBundle.headers()).containsEntry("Authorization", "[REDACTED]")
                    .containsEntry("x-tenant", "acme");
                assertThat(redactedBundle.redactions().payloadOmitted()).isTrue();
                assertThat(redactedBundle.redactions().tracesOmitted()).isTrue();

                // Unknown task returns 404
                assertThat(operator.get("/api/tasks/999999999/export").statusCode()).isEqualTo(404);
            }
        }
    }
}
