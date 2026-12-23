package io.github.khopland.varde.ui;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.junit.VardeExtension;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

class UiUsersTest {

    private static final TypeRef<String> STRING = TypeRef.of(String.class);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .internalTopic(InternalTopic.of("mail", STRING, TopicOptions.builder().retryPolicy(RetryPolicy.none()).build(),
            _ -> Decision.deadLetter(new IllegalStateException("boom")))));

    /** Takes the name of the user from a header, as behind a proxy that signs people in. */
    private VardeUiServer server() {
        return VardeUiServer.builder(ext.varde(), ext.dataSource()).port(0).users(request -> {
            String name = request.getRequestHeaders().getFirst(UiClient.USER);
            return switch (name) {
                case null -> null;
                case "anna" -> UiUser.operator(name);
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
        VardeAdmin.CompletedTask discarded = ext.varde().admin().topic("mail").recentOutcomes(1).getFirst();
        assertThat(discarded.discardReason()).isEqualTo("duplicate");
        assertThat(discarded.discardedBy()).isEqualTo("anna");
        VardeAdmin.TopicInfo mail =
            ext.varde().admin().cluster().topics().stream().filter(topic -> topic.name().equals("mail")).findFirst().orElseThrow();
        assertThat(mail.pausedReason()).isEqualTo("outage");
        assertThat(mail.pausedBy()).isEqualTo("anna");
    }
}
