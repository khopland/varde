package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.JsonPatch;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.UnreadablePayloadException;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;
import tools.jackson.databind.json.JsonMapper;
import io.github.khopland.varde.VardeAdmin.DeadLetterGroup;
import io.github.khopland.varde.VardeAdmin.PatchFailureMode;
import io.github.khopland.varde.VardeAdmin.PatchPreview;
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.ReviveOptions;
import io.github.khopland.varde.VardeAdmin.ReviveResult;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** Tests dead-letter grouping by error signature, bulk JSON patch preview/revive, and rate-limited revive. */
class DeadLetterOpsTest {

    record OrderPayload(String orderId, String currency, int amount) {}

    @VardeName("orders")
    interface OrderTopic extends TopicSpec<OrderPayload> {}

    @VardeName("singular-orders")
    interface SingularTopic extends TopicSpec<String> {}

    private static Varde startVarde(DataSource ds, TaskHandler<OrderPayload> orderHandler, TaskHandler<String> singularHandler) {
        Varde varde = Varde.builder(ds)
            .migrateSchema(true)
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .handler(TopicHandler.forTopic(OrderTopic.class)
                .configure(opts -> opts.retryPolicy(RetryPolicy.none().deadLetterAt(UnreadablePayloadException.class)))
                .handle(orderHandler))
            .handler(TopicHandler.forTopic(SingularTopic.class)
                .configure(opts -> opts.ordering(Ordering.SINGULAR).retryPolicy(RetryPolicy.none()))
                .handle(singularHandler))
            .build();
        varde.start();
        return varde;
    }

    private static void awaitDeadLetters(Varde varde, String topic, long expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (varde.admin().topic(topic).stats().deadLetter() < expected && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(varde.admin().topic(topic).stats().deadLetter()).isEqualTo(expected);
    }

    @Test
    void groupsDeadLettersByNormalizedSignatureAndFiltersBySignature() throws Exception {
        try (HikariDataSource ds = TestDb.create(6);
             Varde varde = startVarde(ds, task -> {
                 if (task.identifier().startsWith("conn-")) {
                     throw new IllegalStateException("Connection refused to Stripe");
                 }
                 return Decision.deadLetter(new IllegalArgumentException("Bad currency: " + task.payload().currency()));
             }, _ -> Decision.success())) {

            for (int i = 0; i < 3; i++) {
                varde.push(OrderTopic.class, "conn-" + i, new OrderPayload("o" + i, "USD", 100));
            }
            for (int i = 0; i < 2; i++) {
                varde.push(OrderTopic.class, "bad-" + i, new OrderPayload("b" + i, "XXX", 50));
            }
            awaitDeadLetters(varde, "orders", 5);

            List<DeadLetterGroup> groups = varde.admin().topic(OrderTopic.class).deadLetterGroups(10);
            assertThat(groups).hasSize(2);
            assertThat(groups.get(0).count()).isEqualTo(3);
            assertThat(groups.get(0).signature()).startsWith(IllegalStateException.class.getName() + " @ ");
            assertThat(groups.get(1).count()).isEqualTo(2);
            assertThat(groups.get(1).signature()).startsWith(IllegalArgumentException.class.getName() + " @ ");

            Selector badOnly = Selector.builder(OrderTopic.class)
                .errorSignature(groups.get(1).signature())
                .limit(100)
                .build();
            assertThat(varde.admin().count(SelectorScope.DEAD_LETTER, badOnly)).isEqualTo(2);
            assertThat(varde.admin().preview(SelectorScope.DEAD_LETTER, badOnly))
                .extracting(VardeAdmin.TaskSummary::identifier)
                .containsExactlyInAnyOrder("bad-0", "bad-1");

            // Discarding only one signature leaves the other group intact
            assertThat(varde.admin().tasks(badOnly).discard("invalid currency", "ops")).isEqualTo(2);
            assertThat(varde.admin().topic(OrderTopic.class).deadLetterGroups(10))
                .singleElement()
                .satisfies(g -> assertThat(g.count()).isEqualTo(3));
        }
    }

    @Test
    void rateLimitedReviveStaggersRunAtAndChainsPagesAndProtectsSingularLanes() throws Exception {
        AtomicBoolean fail = new AtomicBoolean(true);
        try (HikariDataSource ds = TestDb.create(6);
             Varde varde = startVarde(ds,
                 _ -> fail.get() ? Decision.deadLetter(new RuntimeException("boom")) : Decision.success(),
                 _ -> fail.get() ? Decision.deadLetter(new RuntimeException("singular-boom")) : Decision.success())) {

            for (int i = 0; i < 6; i++) {
                varde.push(OrderTopic.class, "o-" + i, new OrderPayload("o" + i, "USD", 10));
            }
            for (int i = 0; i < 3; i++) {
                varde.push(SingularTopic.class, "lane-a", "msg-" + i);
            }
            awaitDeadLetters(varde, "orders", 6);
            awaitDeadLetters(varde, "singular-orders", 3);

            varde.admin().topic(OrderTopic.class).pause("inspecting", "test");
            varde.admin().topic(SingularTopic.class).pause("inspecting", "test");
            fail.set(false);

            // Page 1: 4 tasks at 2/sec (burst 2 -> 1s per tick: tasks 0,1 at T0; tasks 2,3 at T0+1s; nextRunAt = T0+2s)
            Instant startAt = Instant.now().truncatedTo(ChronoUnit.MICROS).plusSeconds(60);
            Selector page1Sel = Selector.builder(OrderTopic.class).limit(4).build();
            ReviveResult page1 = varde.admin().tasks(page1Sel).revive(ReviveOptions.atRate(2.0, 2).withStartAt(startAt));
            assertThat(page1.revived()).isEqualTo(4);
            assertThat(page1.nextRunAt()).isEqualTo(startAt.plusSeconds(2));

            // Page 2: remaining 2 tasks chained from page1.nextRunAt() -> at T0+2s
            ReviveResult page2 = varde.admin().tasks(page1Sel).revive(ReviveOptions.atRate(2.0, 2).withStartAt(page1.nextRunAt()));
            assertThat(page2.revived()).isEqualTo(2);
            assertThat(page2.nextRunAt()).isEqualTo(startAt.plusSeconds(3));

            List<QueuedTask> queued = varde.admin().topic(OrderTopic.class).queuedTasks(QueueState.SCHEDULED, 0, 20);
            assertThat(queued).hasSize(6);
            assertThat(queued.get(0).runAt()).isEqualTo(queued.get(1).runAt());
            assertThat(Duration.between(queued.get(0).runAt(), queued.get(2).runAt())).isEqualTo(Duration.ofSeconds(1));
            assertThat(Duration.between(queued.get(0).runAt(), queued.get(4).runAt())).isEqualTo(Duration.ofSeconds(2));

            // SINGULAR paced revive sets lane_slot = -task_id on staged tasks
            ReviveResult singularRes = varde.admin().tasks(Selector.builder(SingularTopic.class).limit(10).build())
                .revive(ReviveOptions.atRate(1.0).withStartAt(startAt));
            assertThat(singularRes.revived()).isEqualTo(3);

            try (Connection conn = ds.getConnection();
                 PreparedStatement ps = conn.prepareStatement(
                     "SELECT task_id, stage, lane_slot FROM varde.run_queue WHERE topic_id = (SELECT id FROM varde.topic WHERE name = 'singular-orders') ORDER BY task_id");
                 ResultSet rs = ps.executeQuery()) {
                int count = 0;
                while (rs.next()) {
                    long id = rs.getLong("task_id");
                    assertThat(rs.getInt("stage")).isEqualTo(2);
                    assertThat(rs.getLong("lane_slot")).isEqualTo(-id);
                    count++;
                }
                assertThat(count).isEqualTo(3);
            }
        }
    }

    @Test
    void previewsAndAppliesBulkJsonPatchWithCodecValidation() throws Exception {
        List<OrderPayload> processed = new CopyOnWriteArrayList<>();
        try (HikariDataSource ds = TestDb.create(6);
             Varde varde = startVarde(ds, task -> {
                 if ("BAD".equals(task.payload().currency())) {
                     return Decision.deadLetter(new IllegalArgumentException("Unsupported currency BAD"));
                 }
                 processed.add(task.payload());
                 return Decision.success();
             }, _ -> Decision.success())) {

            varde.push(OrderTopic.class, "o-1", new OrderPayload("o-1", "BAD", 100));
            varde.push(OrderTopic.class, "o-2", new OrderPayload("o-2", "BAD", 200));
            varde.admin().topic(OrderTopic.class).pushRaw(new VardeAdmin.ManualTask(
                "o-bin", "bin", new byte[] { 1, 2, 3 }, Map.of(), Insertion.APPEND, null, false, null));
            awaitDeadLetters(varde, "orders", 3);

            JsonPatch patch = JsonPatch.of(
                JsonPatch.replace("/currency", "\"USD\""),
                JsonPatch.setIfAbsent("/amount", "999"));
            Selector all = Selector.builder(OrderTopic.class).limit(100).build();

            PatchPreview preview = varde.admin().previewPatch(all, patch);
            assertThat(preview.inspected()).isEqualTo(3);
            assertThat(preview.valid()).isEqualTo(2);
            assertThat(preview.invalid()).isEqualTo(0);
            assertThat(preview.skippedNonJson()).isEqualTo(1);
            assertThat(preview.samples()).hasSize(3);

            // ABORT_BATCH revives nothing because o-bin is non-JSON
            ReviveResult aborted = varde.admin().reviveWithPatch(all, patch, PatchFailureMode.ABORT_BATCH, ReviveOptions.immediate());
            assertThat(aborted.revived()).isEqualTo(0);
            assertThat(aborted.skippedTaskIds()).hasSize(1);
            assertThat(varde.admin().topic(OrderTopic.class).stats().deadLetter()).isEqualTo(3);

            // SKIP_INVALID revives the 2 valid JSON tasks and leaves the binary task dead-lettered
            ReviveResult applied = varde.admin().reviveWithPatch(all, patch, PatchFailureMode.SKIP_INVALID, ReviveOptions.immediate());
            assertThat(applied.revived()).isEqualTo(2);
            assertThat(applied.skippedTaskIds()).hasSize(1);

            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (processed.size() < 2 && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(processed).containsExactlyInAnyOrder(
                new OrderPayload("o-1", "USD", 100),
                new OrderPayload("o-2", "USD", 200));
            assertThat(varde.admin().topic(OrderTopic.class).stats().deadLetter()).isEqualTo(1);

            // Invalid patch that breaks codec fails validation in preview
            JsonPatch badPatch = JsonPatch.of(JsonPatch.replace("/amount", "\"not-a-number\""));
            varde.push(OrderTopic.class, "o-3", new OrderPayload("o-3", "BAD", 50));
            awaitDeadLetters(varde, "orders", 2);
            PatchPreview badPreview = varde.admin().previewPatch(
                Selector.builder(OrderTopic.class).identifier("o-3").limit(10).build(), badPatch);
            assertThat(badPreview.invalid()).isEqualTo(1);
            assertThat(badPreview.valid()).isEqualTo(0);
            assertThat(badPreview.samples().getFirst().error()).isNotBlank();
        }
    }

    @Test
    void jsonPatchEngineSupportsAllRfc6902AndSetIfAbsentOps() {
        byte[] input = "{\"a\":1,\"b\":null,\"nested\":{\"x\":10},\"arr\":[1,2]}".getBytes(StandardCharsets.UTF_8);
        JsonPatch patch = JsonPatch.of(
            JsonPatch.add("/added", "\"hi\""),
            JsonPatch.setIfAbsent("/b", "\"filled\""),
            JsonPatch.setIfAbsent("/a", "99"),
            JsonPatch.copy("/nested/x", "/copied"),
            JsonPatch.move("/nested/x", "/moved"),
            JsonPatch.remove("/nested"),
            JsonPatch.add("/arr/-", "3"));
        String out = new String(JsonPatchEngine.apply(input, patch), StandardCharsets.UTF_8);
        assertThat(out).contains("\"a\":1", "\"b\":\"filled\"", "\"added\":\"hi\"", "\"copied\":10", "\"moved\":10", "\"arr\":[1,2,3]");
        assertThat(out).doesNotContain("\"nested\"");

        assertThatThrownBy(() -> JsonPatchEngine.apply(input, JsonPatch.of(JsonPatch.remove("/missing"))))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
