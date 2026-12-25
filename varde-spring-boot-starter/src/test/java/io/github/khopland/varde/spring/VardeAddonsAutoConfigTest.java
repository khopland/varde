package io.github.khopland.varde.spring;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.UiUser;
import io.github.khopland.varde.ui.VardeUiServer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
    classes = VardeAddonsAutoConfigTest.TestApp.class,
    properties = {
        "varde.heartbeat-interval=250ms",
        "varde.node-lease=2s",
        "varde.dedicated-heartbeat-pool=true",
        "varde.ui.enabled=true",
        "varde.ui.standalone=true",
        "varde.ui.port=0",
        "varde.ui.allowed-hosts=varde.example.com,10.0.0.5:8443"
    }
)
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class VardeAddonsAutoConfigTest {

    static final List<String> HANDLED = new CopyOnWriteArrayList<>();
    static final java.util.concurrent.atomic.AtomicBoolean UI_CONFIGURED = new java.util.concurrent.atomic.AtomicBoolean();

    @VardeName("spring-tick")
    static final class TickHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) {
            HANDLED.add(task.payload());
            return Decision.success();
        }
    }

    @Autowired
    DataSource primaryDataSource;

    @Autowired
    VardeHeartbeatPool heartbeatPool;

    @Autowired
    VardeScheduler scheduler;

    @Autowired
    VardeUiServer uiServer;

    @Autowired
    VardeWorkflows flows;

    @Test
    void autoConfiguresDedicatedHeartbeatPoolRecurringSchedulerAndUiServer() throws Exception {
        // 1) Dedicated heartbeat pool created and isolated from primary HikariDataSource
        assertThat(heartbeatPool.dataSource()).isNotNull().isNotSameAs(primaryDataSource);

        // 2) Recurring schedule bean auto-registered and fires cleanly
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && HANDLED.isEmpty()) {
            Thread.sleep(25);
        }
        assertThat(HANDLED).contains("tick");

        // 3) UI server auto-started on ephemeral port with custom users resolver on reads & writes + CSRF header
        String base = "http://127.0.0.1:" + uiServer.port();
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> unauthHealth = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/health")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(unauthHealth.statusCode()).isEqualTo(403);

        HttpResponse<String> health = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/health"))
                .header("X-Test-User", "admin")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(health.statusCode()).isEqualTo(200);
        assertThat(health.body()).contains("\"status\":\"UP\"");

        // Opened through a proxy at an allowed host, and from a page of some other site
        assertThat(client.send(healthFrom(base, "https://varde.example.com"), HttpResponse.BodyHandlers.ofString())
            .statusCode()).isEqualTo(200);
        assertThat(client.send(healthFrom(base, "https://evil.example"), HttpResponse.BodyHandlers.ofString())
            .statusCode()).isEqualTo(403);

        HttpResponse<String> denied = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/dead-letters/999/revive"))
                .header("X-Varde-Csrf", "1")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(denied.statusCode()).isEqualTo(403);

        HttpResponse<String> allowed = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/dead-letters/999/revive"))
                .header("X-Test-User", "admin")
                .header("X-Varde-Csrf", "1")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(allowed.statusCode()).isEqualTo(200);
        assertThat(allowed.body()).contains("\"revived\":0");
    }

    @Test
    void viewersOnlyLookAndOperatorChangesAreLogged(CapturedOutput output) throws Exception {
        String pause = "http://127.0.0.1:" + uiServer.port() + "/api/topics/spring-none/pause";
        assertThat(statusOf(pause, "viewer")).isEqualTo(403);
        assertThat(statusOf(pause, "stranger")).isEqualTo(403);
        assertThat(output).doesNotContain("/api/topics/spring-none/pause");
        assertThat(statusOf(pause, "admin")).isEqualTo(200);
        assertThat(output).contains("admin did /api/topics/spring-none/pause: 200 {\"paused\":false}");
    }

    private static int statusOf(String url, String user) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder(URI.create(url)).header("X-Test-User", user)
                .header("X-Varde-Csrf", "1").POST(HttpRequest.BodyPublishers.noBody()).build();
            return client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode();
        }
    }

    @Test
    void uiServerGetsTheVardeWorkflowsBeanSoWorkflowAdminActionsWork() throws Exception {
        assertThat(flows).isNotNull();
        String base = "http://127.0.0.1:" + uiServer.port();
        HttpClient client = HttpClient.newHttpClient();
        HttpResponse<String> caps = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/capabilities"))
                .header("X-Test-User", "admin")
                .GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(caps.statusCode()).isEqualTo(200);
        assertThat(caps.body()).contains("\"flow\":true");

        // An admin action on an unknown run reaches VardeWorkflows instead of answering 404 for a missing route
        HttpResponse<String> cancel = client.send(
            HttpRequest.newBuilder(URI.create(base + "/api/flows/runs/" + java.util.UUID.randomUUID() + "/cancel"))
                .header("X-Test-User", "admin")
                .header("X-Varde-Csrf", "1")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
        assertThat(cancel.statusCode()).isEqualTo(200);
        assertThat(cancel.body()).contains("false");
        assertThat(UI_CONFIGURED.get()).isTrue();
    }

    private static HttpRequest healthFrom(String base, String origin) {
        return HttpRequest.newBuilder(URI.create(base + "/api/health"))
            .header("X-Test-User", "admin")
            .header("Origin", origin)
            .GET().build();
    }

    @SpringBootApplication
    static class TestApp {
        @Bean(destroyMethod = "close")
        EmbeddedVardePostgres.TestDatabase testDatabase() {
            return EmbeddedVardePostgres.createDatabase();
        }

        @Bean
        DataSource dataSource(EmbeddedVardePostgres.TestDatabase testDatabase) {
            return testDatabase.dataSource();
        }

        @Bean
        TickHandler tickHandler() {
            return new TickHandler();
        }

        @Bean
        RecurringSchedule<String> fastSchedule() {
            return RecurringSchedule.fixedRate("fast-tick", TickHandler.class, "tick-1", "tick", Duration.ofMillis(80));
        }

        @Bean
        VardeUiConfigurer uiConfigurer() {
            return builder -> {
                UI_CONFIGURED.set(true);
                builder.users(request -> {
                    String name = request.getRequestHeaders().getFirst("X-Test-User");
                    if ("admin".equals(name)) {
                        return UiUser.operator(name);
                    }
                    if ("viewer".equals(name)) {
                        return UiUser.viewer(name);
                    }
                    return null;
                });
            };
        }
    }
}
