package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static io.github.khopland.varde.quarkus.deployment.TestApp.send;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The dashboard, for users that Quarkus knows. */
class UiTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.http.root-path", "/shop")
        .overrideConfigKey("quarkus.varde.ui.enabled", "true")
        .overrideConfigKey("quarkus.varde.ui.path", "/ops/queue")
        .overrideRuntimeConfigKey("quarkus.varde.ui.operator-roles", "ops")
        .overrideConfigKey("quarkus.http.auth.basic", "true")
        .overrideConfigKey("quarkus.security.users.embedded.enabled", "true")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.plain-text", "true")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.users.alice", "a")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.users.bob", "b")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.roles.alice", "ops")
        .overrideRuntimeConfigKey("quarkus.security.users.embedded.roles.bob", "other");

    private static final String API = "/ops/queue/api";

    static class Jobs {
        @VardeTask(name = "job")
        void job(String payload) {}
    }

    @Inject
    Varde varde;

    private static String[] as(String user) {
        return new String[] {"Authorization",
            "Basic " + Base64.getEncoder().encodeToString((user + ":" + user.charAt(0)).getBytes(StandardCharsets.UTF_8)),
            "X-Varde-CSRF", "1"};
    }

    @Test
    void onlyThoseWhoAreSignedInSeeAnything() throws Exception {
        HttpResponse<String> nobody = get(API + "/health");
        assertThat(nobody.statusCode()).isEqualTo(403);
        assertThat(nobody.headers().firstValue("X-Frame-Options")).hasValue("DENY");
        assertThat(get(API + "/capabilities", as("bob")).body()).contains("\"user\":\"bob\"", "\"writable\":false");
        assertThat(get(API + "/capabilities", as("alice")).body()).contains("\"user\":\"alice\"", "\"writable\":true");
    }

    @Test
    void onlyOperatorsChangeThings() throws Exception {
        varde.push(TopicRef.of("job", String.class), "1", "x");
        assertThat(send("POST", API + "/topics/job/pause", "{}", as("bob")).statusCode()).isEqualTo(403);
        assertThat(send("POST", API + "/topics/job/pause", "{\"reason\":\"test\"}", as("alice")).statusCode()).isEqualTo(200);
        assertThat(varde.admin().cluster().topics()).anyMatch(topic -> topic.name().equals("job") && topic.paused()
            && "alice".equals(topic.pausedBy()));
        varde.admin().topic("job").resume();
    }

    @Test
    void aRequestThatIsTooLargeIsRefused() throws Exception {
        assertThat(send("POST", API + "/topics/job/pause", "x".repeat(70_000), as("alice")).statusCode()).isEqualTo(413);
    }

    @Test
    void theApplicationsOtherPathsAreLeftAlone() throws Exception {
        assertThat(get("/ops/other").statusCode()).isEqualTo(404);
        assertThat(get("/ops/queuex").statusCode()).isEqualTo(404);
    }
}
