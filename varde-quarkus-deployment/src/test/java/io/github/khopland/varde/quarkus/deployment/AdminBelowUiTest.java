package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static io.github.khopland.varde.quarkus.deployment.TestApp.send;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.khopland.varde.quarkus.VardeTask;

import io.quarkus.test.QuarkusExtensionTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** By default, the admin API is below the path of the dashboard, which answers every other path there. */
class AdminBelowUiTest {
    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.http.root-path", "/shop")
        .overrideConfigKey("quarkus.varde.admin.enabled", "true")
        .overrideConfigKey("quarkus.varde.ui.enabled", "true")
        .overrideRuntimeConfigKey("quarkus.varde.ui.mode", "dev");

    static class Mails {
        @VardeTask(name = "mail")
        void send(String mail) {}
    }

    @Test
    void bothAnswer() throws Exception {
        assertThat(get("/varde/admin/topics").body()).startsWith("[").contains("\"mail\"");
        assertThat(send("POST", "/varde/admin/topics/mail/pause", "{\"reason\":\"test\"}").statusCode()).isEqualTo(200);
        assertThat(get("/varde/admin/feeds").body()).startsWith("[");
        assertThat(get("/varde/admin/tasks/999").statusCode()).isEqualTo(404);
        assertThat(get("/varde/administration").headers().firstValue("Content-Type")).hasValueSatisfying(type -> assertThat(type).contains("html"));
        assertThat(get("/varde/api/topics").body()).contains("\"mail\"");
        assertThat(send("POST", "/varde/api/topics/mail/resume", null, "X-Varde-Csrf", "1").statusCode()).isEqualTo(200);
    }
}
