package io.github.khopland.varde.ui;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeUiTest {

    private static final TopicRef<String> UI_TOPIC = TopicRef.of("ui+orders", String.class);

    private final AtomicBoolean failOnce = new AtomicBoolean(true);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .topic(UI_TOPIC, TopicOptions.builder()
            .retryPolicy(RetryPolicy.none())
            .concurrency(1)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if (failOnce.compareAndSet(true, false)) {
                return Decision.deadLetter(new IllegalStateException("ui-boom"));
            }
            handled.add(task.payload());
            return Decision.success();
        })
    );

    @Test
    void servesDashboardWithStrictCspEnforcesAuthOnReadsAndWritesCsrfOriginAndPathParsing() throws Exception {
        // H-D: Refuses to start on non-loopback interface without an authorizer
        try (VardeUiServer unsafe = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .host("0.0.0.0")
            .port(0)
            .build()) {
            assertThatThrownBy(unsafe::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("non-loopback");
        }

        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0)
            .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
            .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();

            // 1) Dashboard HTML + external /app.js with strict CSP and zero inline onclick handlers (H-C)
            HttpResponse<String> html = client.send(
                HttpRequest.newBuilder(URI.create(base + "/")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(html.statusCode()).isEqualTo(200);
            assertThat(html.body()).contains("Varde Admin").doesNotContain("onclick=");
            assertThat(html.headers().firstValue("Content-Security-Policy")).isPresent()
                .get().asString().contains("script-src 'self'");
            assertThat(html.headers().firstValue("X-Frame-Options")).contains("DENY");
            assertThat(html.headers().firstValue("X-Content-Type-Options")).contains("nosniff");

            HttpResponse<String> js = client.send(
                HttpRequest.newBuilder(URI.create(base + "/app.js")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(js.statusCode()).isEqualTo(200);
            assertThat(js.body()).contains("X-Varde-Csrf").doesNotContain("innerHTML");

            // 2) H-D: Unauthenticated GET /api/health and cross-origin requests are rejected (403)
            HttpResponse<String> unauthRead = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(unauthRead.statusCode()).isEqualTo(403);

            HttpResponse<String> badOrigin = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/health"))
                    .header("Authorization", "Bearer secret")
                    .header("Origin", "https://evil.example")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(badOrigin.statusCode()).isEqualTo(403);

            // 3) Authorized GET /api/health
            HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/health"))
                    .header("Authorization", "Bearer secret")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(health.statusCode()).isEqualTo(200);
            assertThat(health.body()).contains("\"status\":\"UP\"");

            // Malformed topic path returns 404 (not 500 StringIndexOutOfBounds)
            HttpResponse<String> badPath = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/topics/dead-letters"))
                    .header("Authorization", "Bearer secret")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(badPath.statusCode()).isEqualTo(404);

            // 4) Push failing task on topic with literal '+' -> appears in single-query /api/topics & dead-letters
            PushResult pushed = ext.varde().push(TaskDraft.of(UI_TOPIC, "ord-1", "payload-1"));
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (System.nanoTime() < deadline && ext.varde().admin().deadLetters(UI_TOPIC, 5).isEmpty()) {
                Thread.sleep(20);
            }

            HttpResponse<String> topics = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/topics"))
                    .header("Authorization", "Bearer secret")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(topics.body()).contains("\"name\":\"ui+orders\"").contains("\"deadLetter\":1");

            // Literal '+' in topic path segment must NOT turn into space
            HttpResponse<String> dls = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/topics/ui+orders/dead-letters"))
                    .header("Authorization", "Bearer secret")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(dls.statusCode()).isEqualTo(200);
            assertThat(dls.body()).contains("ui-boom");

            // 5) POST without CSRF header -> 403 even with valid Authorization
            HttpResponse<String> noCsrf = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/dead-letters/" + pushed.taskId() + "/revive"))
                    .header("Authorization", "Bearer secret")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(noCsrf.statusCode()).isEqualTo(403);

            // 6) Authorized POST revive with CSRF header -> task revives and succeeds
            HttpResponse<String> revived = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/dead-letters/" + pushed.taskId() + "/revive"))
                    .header("Authorization", "Bearer secret")
                    .header("X-Varde-Csrf", "1")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(revived.statusCode()).isEqualTo(200);
            assertThat(revived.body()).contains("\"revived\":1");

            ext.awaitIdle(UI_TOPIC, Duration.ofSeconds(5));
            assertThat(handled).containsExactly("payload-1");

            // 7) Replay succeeded outcome via HTTP API
            var outcomes = ext.varde().admin().recentOutcomes(UI_TOPIC, 5);
            assertThat(outcomes).hasSize(1);
            String completedAt = URLEncoder.encode(outcomes.getFirst().completedAt().toString(), StandardCharsets.UTF_8);
            HttpResponse<String> replayed = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/outcomes/" + outcomes.getFirst().taskId() + "/replay?completedAt=" + completedAt))
                    .header("Authorization", "Bearer secret")
                    .header("X-Varde-Csrf", "1")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(replayed.statusCode()).isEqualTo(200);
            assertThat(replayed.body()).contains("replayedTaskId");

            ext.awaitIdle(UI_TOPIC, Duration.ofSeconds(5));
            assertThat(handled).containsExactly("payload-1", "payload-1");
        }
    }
}
