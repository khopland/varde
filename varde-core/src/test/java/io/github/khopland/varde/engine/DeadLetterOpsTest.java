package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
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
import io.github.khopland.varde.VardeAdmin.QueueState;
import io.github.khopland.varde.VardeAdmin.QueuedTask;
import io.github.khopland.varde.VardeAdmin.ReviveOptions;
import io.github.khopland.varde.VardeAdmin.ReviveResult;
import io.github.khopland.varde.VardeAdmin.Selector;
import io.github.khopland.varde.VardeAdmin.SelectorScope;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/** Tests dead-letter grouping by error signature and rate-limited revive. */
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
}
