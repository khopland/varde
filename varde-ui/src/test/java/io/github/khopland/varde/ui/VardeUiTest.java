package io.github.khopland.varde.ui;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.Year;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.KeyTopicFamily;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdminObserver;
import io.github.khopland.varde.VardeBinding;
import io.github.khopland.varde.junit.VardeExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeUiTest {

    private static final TopicRef<String> UI_TOPIC = TopicRef.of("ui+orders", String.class);

    private final AtomicBoolean failOnce = new AtomicBoolean(true);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<VardeAdminObserver.Event> adminEvents = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .adminObserver(adminEvents::add)
        .topic(UI_TOPIC, TopicOptions.builder()
            .retryPolicy(RetryPolicy.none())
            .concurrency(1)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(20))
            .build(), task -> {
            if ("bulk-poison".equals(task.payload()) || failOnce.compareAndSet(true, false)) {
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

            // Per-attempt history of the dead letter
            HttpResponse<String> attempts = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/tasks/" + pushed.taskId() + "/attempts"))
                    .header("Authorization", "Bearer secret")
                    .GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(attempts.statusCode()).isEqualTo(200);
            assertThat(attempts.body()).contains("\"attempt\":1").contains("ui-boom");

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

    @Test
    void exposesQueuedTasksSearchNodesAndOperatorActions() throws Exception {
        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0)
            .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
            .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();

            // The dashboard script wires every operator action through the CSRF-protected API
            String js = get(client, base + "/app.js").body();
            assertThat(js).contains("/discard", "/run-now", "/cancel", "/pause", "/resume", "/api/tasks/search", "/api/nodes", "/tasks?after=", "/outcome-counts?", "&beforeAt=")
                .doesNotContain("innerHTML");

            // Dead letter -> discard over HTTP records a DISCARDED outcome
            PushResult poisoned = ext.varde().push(TaskDraft.of(UI_TOPIC, "dl-1", "poison"));
            awaitTrue(() -> !ext.varde().admin().deadLetters(UI_TOPIC, 5).isEmpty());
            HttpResponse<String> discarded = post(client, base + "/api/dead-letters/" + poisoned.taskId() + "/discard");
            assertThat(discarded.statusCode()).isEqualTo(200);
            assertThat(discarded.body()).contains("\"discarded\":1");
            HttpResponse<String> outcomes = get(client, base + "/api/topics/ui+orders/outcomes?limit=10");
            assertThat(outcomes.body()).contains("\"outcome\":\"DISCARDED\"");
            // Windowed, filtered and keyset-paged outcome history plus per-outcome counts
            String from = URLEncoder.encode(Instant.now().minusSeconds(3600).toString(), StandardCharsets.UTF_8);
            assertThat(get(client, base + "/api/topics/ui+orders/outcomes?outcome=discarded&from=" + from).body())
                .contains("\"taskId\":" + poisoned.taskId(), "\"lastError\":");
            assertThat(get(client, base + "/api/topics/ui+orders/outcomes?outcome=SUCCEEDED").body()).isEqualTo("[]");
            assertThat(get(client, base + "/api/topics/ui+orders/outcomes?beforeAt=1970-01-02T00:00:00Z").body())
                .isEqualTo("[]");
            assertThat(get(client, base + "/api/topics/ui+orders/outcome-counts?from=" + from).body())
                .contains("\"total\":1", "\"DISCARDED\":1", "\"SUCCEEDED\":0");
            assertThat(get(client, base + "/api/topics/ui+orders/outcomes?from=yesterday").statusCode()).isEqualTo(400);
            // Passing ?to=<past> without ?from anchors the default window at `to` instead of returning 400
            String pastTo = URLEncoder.encode(Instant.now().minus(Duration.ofDays(30)).toString(), StandardCharsets.UTF_8);
            HttpResponse<String> pastOutcomes = get(client, base + "/api/topics/ui+orders/outcomes?to=" + pastTo);
            assertThat(pastOutcomes.statusCode()).isEqualTo(200);
            assertThat(pastOutcomes.body()).isEqualTo("[]");
            HttpResponse<String> pastCounts = get(client, base + "/api/topics/ui+orders/outcome-counts?to=" + pastTo);
            assertThat(pastCounts.statusCode()).isEqualTo(200);
            assertThat(pastCounts.body()).contains("\"total\":0");

            // Bulk dead-letter actions by topic, optionally narrowed to one identifier, in bounded batches
            assertThat(js).contains("/dead-letters/", "dlReviveAllBtn", "dlDiscardAllBtn");
            for (String ident : List.of("bulk-a", "bulk-a", "bulk-b")) {
                ext.varde().push(TaskDraft.of(UI_TOPIC, ident, "bulk-poison"));
            }
            awaitTrue(() -> ext.varde().admin().stats(UI_TOPIC).deadLetter() == 3);
            assertThat(post(client, base + "/api/topics/ui+orders/dead-letters/discard?identifier=bulk-a&limit=1").body())
                .contains("\"discarded\":1");
            assertThat(post(client, base + "/api/topics/ui+orders/dead-letters/discard?identifier=bulk-a").body())
                .contains("\"discarded\":1");
            assertThat(post(client, base + "/api/topics/ui+orders/dead-letters/discard?identifier=bulk-a").body())
                .contains("\"discarded\":0");
            assertThat(ext.varde().admin().deadLetters(UI_TOPIC, 0, 10)).extracting(VardeAdmin.DeadLetterTask::identifier)
                .containsExactly("bulk-b");
            assertThat(post(client, base + "/api/topics/ui+orders/dead-letters/discard").body()).contains("\"discarded\":1");
            assertThat(post(client, base + "/api/topics/no-such/dead-letters/revive").body()).contains("\"revived\":0");

            // Pause, then queue one delayed and two ready tasks; nothing is claimed while paused
            assertThat(post(client, base + "/api/topics/ui+orders/pause").body()).contains("\"paused\":true");
            assertThat(get(client, base + "/api/topics").body()).contains("\"paused\":true");
            PushResult delayed = ext.varde().push(TaskDraft.builder(UI_TOPIC, "later-1").payload("later").delay(Duration.ofHours(1)).build());
            PushResult ready1 = ext.varde().push(TaskDraft.of(UI_TOPIC, "ready-1", "r1"));
            PushResult ready2 = ext.varde().push(TaskDraft.of(UI_TOPIC, "ready-2", "r2"));

            // Keyset paging over queued tasks, with and without a state filter
            String page1 = get(client, base + "/api/topics/ui+orders/tasks?after=0&limit=2").body();
            assertThat(page1).contains("\"taskId\":" + delayed.taskId(), "\"taskId\":" + ready1.taskId())
                .doesNotContain("\"taskId\":" + ready2.taskId());
            String page2 = get(client, base + "/api/topics/ui+orders/tasks?after=" + ready1.taskId() + "&limit=2").body();
            assertThat(page2).contains("\"taskId\":" + ready2.taskId()).doesNotContain("\"taskId\":" + ready1.taskId());
            String scheduledOnly = get(client, base + "/api/topics/ui+orders/tasks?state=scheduled").body();
            assertThat(scheduledOnly).contains("\"state\":\"SCHEDULED\"").doesNotContain("\"state\":\"READY\"");
            assertThat(get(client, base + "/api/topics/ui+orders/tasks?state=bogus").statusCode()).isEqualTo(400);

            // Cancel one ready task, run the delayed one now, then resume: the rest drains
            assertThat(post(client, base + "/api/tasks/" + ready2.taskId() + "/cancel").body()).contains("\"cancelled\":1");
            assertThat(post(client, base + "/api/tasks/" + delayed.taskId() + "/run-now").body()).contains("\"promoted\":1");
            assertThat(post(client, base + "/api/topics/ui+orders/resume").body()).contains("\"resumed\":true");
            ext.awaitIdle(UI_TOPIC, Duration.ofSeconds(5));
            assertThat(handled).containsExactlyInAnyOrder("later", "r1");

            // Search by identifier across queue, dead letters and outcomes; list nodes
            String found = get(client, base + "/api/tasks/search?identifier=dl-1").body();
            assertThat(found).contains("\"taskId\":" + poisoned.taskId(), "\"state\":\"discarded\"");
            assertThat(get(client, base + "/api/tasks/search").statusCode()).isEqualTo(400);
            assertThat(get(client, base + "/api/nodes").body()).contains("\"alive\":true");
        }
    }

    @Test
    void deletesRetiredTopicAndRefusesRegisteredOrBusyTopics() throws Exception {
        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0)
            .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
            .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();
            assertThat(get(client, base + "/app.js").body()).contains("/delete");

            // A topic this node registers is refused with the reason in the error
            HttpResponse<String> registered = post(client, base + "/api/topics/ui+orders/delete");
            assertThat(registered.statusCode()).isEqualTo(409);
            assertThat(registered.body()).contains("registered on this node");

            // A producer-only topic with a queued task is refused until the task is cancelled
            TopicRef<String> retired = TopicRef.of("ui-retired", String.class);
            PushResult queued = ext.varde().push(TaskDraft.of(retired, "r-1", "x"));
            assertThat(post(client, base + "/api/topics/ui-retired/delete").statusCode()).isEqualTo(409);
            assertThat(ext.varde().admin().cancel(queued.taskId())).isEqualTo(1);

            HttpResponse<String> deleted = post(client, base + "/api/topics/ui-retired/delete");
            assertThat(deleted.statusCode()).isEqualTo(200);
            assertThat(deleted.body()).contains("\"deleted\":true", "\"outcomes\":1");
            assertThat(get(client, base + "/api/topics").body()).doesNotContain("ui-retired");
            assertThat(post(client, base + "/api/topics/ui-retired/delete").statusCode()).isEqualTo(404);
        }
    }

    @Test
    void propagatesResolvedActorToAdminObserverOnPostMutations() throws Exception {
        adminEvents.clear();
        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0)
            .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
            .actorResolver(ex -> ex.getRequestHeaders().getFirst("X-Operator"))
            .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();

            HttpResponse<String> paused = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/topics/ui+orders/pause"))
                    .header("Authorization", "Bearer secret")
                    .header("X-Varde-Csrf", "1")
                    .header("X-Operator", "operator-ida")
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(paused.statusCode()).isEqualTo(200);
            assertThat(adminEvents).hasSize(1);
            assertThat(adminEvents.getFirst().actor()).isEqualTo("operator-ida");
            assertThat(adminEvents.getFirst().action()).isEqualTo(VardeAdminObserver.Action.PAUSE);
            assertThat(adminEvents.getFirst().topic()).isEqualTo("ui+orders");
            assertThat(adminEvents.getFirst().affected()).isEqualTo(1);
        }
    }

    @Test
    void exposesRuntimeMountedTopicsAndTopicFamiliesWithActivationEndpoints() throws Exception {
        KeyTopic runtimeTopic = ext.varde().keyTopic("ui-runtime-topic", TopicOptions.builder()
            .concurrency(1)
            .pollInterval(Duration.ofMillis(20))
            .build());
        KeyTopicFamily<Year> yearly = ext.varde().yearlyKeyTopic("ui-billing")
            .options(TopicOptions.builder().concurrency(1).pollInterval(Duration.ofMillis(20)).build())
            .keys(Year.of(2025));
        List<String> processed = new CopyOnWriteArrayList<>();

        try (VardeBinding _ = VardeBinding.of(
            runtimeTopic.handle(id -> Decision.success()),
            yearly.handle((year, task) -> {
                processed.add(year + ":" + task.identifier());
                return Decision.success();
            })
        );
             VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
                 .port(0)
                 .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
                 .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();

            // 1) Runtime-mounted topic and family member topic appear in GET /api/topics
            HttpResponse<String> topics = get(client, base + "/api/topics");
            assertThat(topics.statusCode()).isEqualTo(200);
            assertThat(topics.body())
                .contains("\"name\":\"ui-runtime-topic\"")
                .contains("\"name\":\"ui-billing-2025\"");

            // 2) GET /api/families lists the family and its active key
            HttpResponse<String> families = get(client, base + "/api/families");
            assertThat(families.statusCode()).isEqualTo(200);
            assertThat(families.body())
                .contains("\"name\":\"ui-billing\"")
                .contains("\"activeKeys\":[\"2025\"]");

            // 3) POST activate mounts 2026 live on the engine and processes tasks pushed to it
            HttpResponse<String> activated = post(client, base + "/api/families/ui-billing/keys/2026/activate");
            assertThat(activated.statusCode()).isEqualTo(200);
            assertThat(activated.body()).contains("\"activated\":true");
            assertThat(yearly.activeKeys()).containsExactlyInAnyOrder(Year.of(2025), Year.of(2026));

            yearly.at(Year.of(2026)).push("acct-2026");
            awaitTrue(() -> processed.contains("2026:acct-2026"));

            // 4) POST deactivate removes 2025 from activeKeys and updates GET /api/families
            HttpResponse<String> deactivated = post(client, base + "/api/families/ui-billing/keys/2025/deactivate");
            assertThat(deactivated.statusCode()).isEqualTo(200);
            assertThat(deactivated.body()).contains("\"deactivated\":true");
            assertThat(yearly.activeKeys()).containsExactly(Year.of(2026));

            HttpResponse<String> afterDeactivate = get(client, base + "/api/families");
            assertThat(afterDeactivate.body())
                .contains("\"activeKeys\":[\"2026\"]")
                .contains("\"key\":\"2025\",\"active\":false");
        }
    }

    @Test
    void servesSpaFallbackAndNewAdminEndpoints() throws Exception {
        PushResult pushed = ext.varde().push(TaskDraft.builder(UI_TOPIC, "detail-key-1")
            .payload("detail-payload")
            .delay(Duration.ofHours(1))
            .build());

        try (VardeUiServer ui = VardeUiServer.builder(ext.varde(), ext.dataSource())
            .port(0)
            .authorizer(ex -> "Bearer secret".equals(ex.getRequestHeaders().getFirst("Authorization")))
            .build()) {
            ui.start();
            String base = "http://127.0.0.1:" + ui.port();
            HttpClient client = HttpClient.newHttpClient();

            // SPA deep route falls back to index.html with strict CSP
            HttpResponse<String> spaRoute = client.send(
                HttpRequest.newBuilder(URI.create(base + "/dags")).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            );
            assertThat(spaRoute.statusCode()).isEqualTo(200);
            assertThat(spaRoute.body()).contains("Varde Admin").contains("<div id=\"root\">");
            assertThat(spaRoute.headers().firstValue("Content-Security-Policy")).isPresent()
                .get().asString().contains("script-src 'self'");

            // Capabilities reflect core-only schema (no optional flow/feed/schedule tables installed)
            HttpResponse<String> caps = get(client, base + "/api/capabilities");
            assertThat(caps.statusCode()).isEqualTo(200);
            assertThat(caps.body())
                .contains("\"flow\":false")
                .contains("\"feed\":false")
                .contains("\"recurring\":false")
                .contains("\"writable\":true");

            // Task detail includes payload and real queue metadata
            HttpResponse<String> detail = get(client, base + "/api/tasks/" + pushed.taskId());
            assertThat(detail.statusCode()).isEqualTo(200);
            assertThat(detail.body())
                .contains("detail-payload")
                .contains("detail-key-1")
                .contains("\"priority\":0")
                .contains("\"runAt\":\"");

            // Batch detail returns batch summary and real children (and child task detail includes batchId)
            var batchRes = ext.varde().pushBatch(io.github.khopland.varde.BatchDraft.builder()
                .add(TaskDraft.builder(UI_TOPIC, "batch-child-1").payload("c1").delay(Duration.ofHours(1)).priority(7).build())
                .add(TaskDraft.builder(UI_TOPIC, "batch-child-2").payload("c2").delay(Duration.ofHours(1)).build())
                .build());
            HttpResponse<String> batchDetail = get(client, base + "/api/batches/" + batchRes.batchId());
            assertThat(batchDetail.statusCode()).isEqualTo(200);
            assertThat(batchDetail.body())
                .contains("\"batchId\":" + batchRes.batchId())
                .contains("\"identifier\":\"batch-child-1\"")
                .contains("\"identifier\":\"batch-child-2\"");
            HttpResponse<String> childDetail = get(client, base + "/api/tasks/" + batchRes.children().getFirst().taskId());
            assertThat(childDetail.statusCode()).isEqualTo(200);
            assertThat(childDetail.body())
                .contains("\"batchId\":" + batchRes.batchId())
                .contains("\"priority\":7");

            // Task lineage returns at least the task itself
            HttpResponse<String> lineage = get(client, base + "/api/tasks/" + pushed.taskId() + "/lineage");
            assertThat(lineage.statusCode()).isEqualTo(200);
            assertThat(lineage.body()).contains(String.valueOf(pushed.taskId()));

            // Bulk preview returns matching count + samples without mutating
            String encodedTopic = URLEncoder.encode(UI_TOPIC.name(), StandardCharsets.UTF_8);
            HttpResponse<String> preview = get(client, base + "/api/topics/" + encodedTopic + "/preview?scope=QUEUE&state=SCHEDULED");
            assertThat(preview.statusCode()).isEqualTo(200);
            assertThat(preview.body()).contains("\"count\":").contains(String.valueOf(pushed.taskId()));

            // Rate limit set, list, and clear
            assertThat(post(client, base + "/api/topics/" + encodedTopic + "/rate-limit?permits=15&perMs=1000&burst=30").statusCode())
                .isEqualTo(200);
            HttpResponse<String> limits = get(client, base + "/api/rate-limits");
            assertThat(limits.statusCode()).isEqualTo(200);
            assertThat(limits.body()).contains("ui+orders").contains("\"burst\":30");
            assertThat(post(client, base + "/api/topics/" + encodedTopic + "/rate-limit/clear").statusCode())
                .isEqualTo(200);

            // Index stats, snapshots, batches, and optional module lists return 200 JSON arrays
            assertThat(get(client, base + "/api/index-stats").statusCode()).isEqualTo(200);
            assertThat(get(client, base + "/api/snapshots").statusCode()).isEqualTo(200);
            assertThat(get(client, base + "/api/batches").statusCode()).isEqualTo(200);
            assertThat(get(client, base + "/api/flows").body()).isEqualTo("[]");
            assertThat(get(client, base + "/api/feeds").body()).isEqualTo("[]");
            assertThat(get(client, base + "/api/schedules").body()).isEqualTo("[]");
        }
    }

    private static HttpResponse<String> get(HttpClient client, String url) throws Exception {
        return client.send(
            HttpRequest.newBuilder(URI.create(url)).header("Authorization", "Bearer secret").GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );
    }

    private static HttpResponse<String> post(HttpClient client, String url) throws Exception {
        return client.send(
            HttpRequest.newBuilder(URI.create(url))
                .header("Authorization", "Bearer secret")
                .header("X-Varde-Csrf", "1")
                .POST(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
