package io.github.khopland.varde.engine;

import static io.github.khopland.varde.engine.TestDb.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.UnreadablePayloadException;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.InternalTopic;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** What a node does with a payload that it cannot read, but that a node with another version of the application may. */
class UnreadablePayloadTest {

    /** What this version of the application expects. The tests push plain text instead. */
    record Order(int id) {}

    private static final PayloadCodec<Order> ORDERS = new PayloadCodec<>() {
        @Override
        public String contentType() {
            return "order";
        }

        @Override
        public byte[] encode(Order order) {
            return Integer.toString(order.id()).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Order decode(byte[] bytes) {
            return new Order(Integer.parseInt(new String(bytes, StandardCharsets.UTF_8)));
        }
    };

    private static HikariDataSource ds;

    @BeforeAll
    static void createDatabase() throws Exception {
        ds = TestDb.create(12);
    }

    @AfterAll
    static void closePool() {
        ds.close();
    }

    @Test
    void aNewTaskWaitsForANodeThatCanReadIt() throws Exception {
        String topic = "unreadable-new";
        TopicOptions options = options(RetryPolicy.none());
        long task = TestDb.seed(ds, topic, options, "k").getFirst();
        AtomicInteger read = new AtomicInteger();
        try (Varde before = node(topic, Order.class, options, new AtomicInteger())) {
            before.start();
            await(() -> count("SELECT count(*) FROM varde.run_queue WHERE stage = 2 AND claims > 0 AND task_id = " + task) == 1);
            assertThat(before.admin().find(task).orElseThrow().failures()).isZero();
            assertThat(before.admin().attemptErrors(task).getFirst().error()).contains("UnreadablePayloadException", "stored as 'text'", Order.class.getName());
        }
        try (Varde after = node(topic, String.class, options, read)) {
            after.start();
            await(() -> read.get() == 1);
        }
    }

    @Test
    void anOldTaskFailsLikeAnyOther() throws Exception {
        String topic = "unreadable-old";
        TopicOptions options = options(RetryPolicy.none());
        long task = TestDb.seed(ds, topic, options, "k").getFirst();
        TestDb.update(ds, "UPDATE varde.run_queue SET created_at = now() - interval '2 hours' WHERE task_id = " + task);
        try (Varde varde = node(topic, Order.class, options, new AtomicInteger())) {
            varde.start();
            await(() -> dead(task));
        }
    }

    @Test
    void theRetryPolicyCanMakeItADeadLetterAtOnce() throws Exception {
        String topic = "unreadable-rule";
        TopicOptions options = options(RetryPolicy.standard().deadLetterAt(UnreadablePayloadException.class));
        long task = TestDb.seed(ds, topic, options, "k").getFirst();
        try (Varde varde = node(topic, Order.class, options, new AtomicInteger())) {
            varde.start();
            await(() -> dead(task));
        }
    }

    private static <T> Varde node(String topic, Class<T> type, TopicOptions options, AtomicInteger handled) {
        return Varde.builder(ds).nodeName(topic).migrateSchema(false).listenNotifications(false)
            .codecs(wanted -> wanted.type() == Order.class ? ORDERS : null)
            .internalTopic(InternalTopic.of(topic, type, options, _ -> {
                handled.incrementAndGet();
                return Decision.success();
            })).build();
    }

    private static TopicOptions options(RetryPolicy retries) {
        return TopicOptions.builder().concurrency(1).batchSize(1).retryPolicy(retries).pollInterval(Duration.ofMillis(20)).build();
    }

    private static boolean dead(long task) {
        return count("SELECT count(*) FROM varde.task_outcome WHERE outcome = 6 AND task_id = " + task) == 1;
    }

    private static long count(String sql) {
        try {
            return TestDb.query(ds, sql);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
    }
}
