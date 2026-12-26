package io.github.khopland.varde.quarkus.deployment;

import static io.github.khopland.varde.quarkus.deployment.TestApp.get;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.quarkus.VardeUiConfigurer;
import io.github.khopland.varde.ui.VardeUiServer;

import io.quarkus.test.QuarkusExtensionTest;
import jakarta.inject.Singleton;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The dashboard on a port of its own. */
class UiStandaloneTest {
    static final int PORT = 18_085;

    @RegisterExtension
    static final QuarkusExtensionTest APP = TestApp.with()
        .overrideConfigKey("quarkus.varde.ui.enabled", "true")
        .overrideRuntimeConfigKey("quarkus.varde.ui.standalone", "true")
        .overrideRuntimeConfigKey("quarkus.varde.ui.mode", "dev")
        .overrideRuntimeConfigKey("quarkus.varde.ui.port", String.valueOf(PORT));

    static final AtomicInteger CONFIGURED = new AtomicInteger();

    @Singleton
    static class Configurer implements VardeUiConfigurer {
        @Override
        public void configure(VardeUiServer.Builder builder) {
            CONFIGURED.incrementAndGet();
        }
    }

    @Test
    void itIsNotOnTheApplicationsPort() throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            assertThat(client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + PORT + "/api/capabilities")).build(),
                BodyHandlers.ofString()).body()).contains("\"user\":\"dev\"");
        }
        assertThat(get("/varde/api/capabilities").statusCode()).isEqualTo(404);
        assertThat(CONFIGURED).hasValue(1);
    }
}
