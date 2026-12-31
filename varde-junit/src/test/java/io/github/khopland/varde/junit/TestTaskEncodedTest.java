package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.jackson.JacksonPayloadCodecs;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** {@link TestTask#encoded} round-trips payloads through a {@link PayloadCodec} or {@link PayloadCodecs}. */
class TestTaskEncodedTest {

    record Order(String id, int cents) {}

    /** Has no default constructor or JsonCreator, so Jackson cannot decode it. */
    static final class Unserializable {
        private final String secret;

        Unserializable(String secret) {
            this.secret = secret;
        }

        String secret() {
            return secret;
        }
    }

    static final TopicRef<Order> ORDERS = TopicRef.of("orders", Order.class);
    static final TopicRef<List<Order>> BATCH_ORDERS = TopicRef.of("batch-orders", new TypeRef<List<Order>>() {});
    static final TopicRef<byte[]> RAW_BYTES = TopicRef.of("raw-bytes", byte[].class);
    static final TopicRef<Unserializable> BROKEN = TopicRef.of("broken", Unserializable.class);

    static final class OrdersHandler implements TopicHandler<Order> {
        @Override
        public TopicRef<Order> topic() {
            return ORDERS;
        }

        @Override
        public Decision handle(Task<Order> task) {
            return Decision.success();
        }
    }

    private static final PayloadCodecs JSON = new JacksonPayloadCodecs(JsonMapper.builder().build());

    @Test
    void roundTripsThroughExplicitCodec() {
        PayloadCodec<String> upperCodec = new PayloadCodec<>() {
            @Override
            public String contentType() {
                return "upper";
            }

            @Override
            public byte[] encode(String payload) {
                return payload.toUpperCase(java.util.Locale.ROOT).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }

            @Override
            public String decode(byte[] bytes) {
                return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            }
        };

        TestTask<String> task = TestTask.encoded(upperCodec, "k-1", "hello");
        assertThat(task.topic()).isEqualTo("test");
        assertThat(task.identifier()).isEqualTo("k-1");
        assertThat(task.payload()).isEqualTo("HELLO");
    }

    @Test
    void roundTripsThroughTopicAndPayloadCodecsIncludingGenericTypes() {
        Order original = new Order("ord-1", 4200);
        TestTask<Order> single = TestTask.encoded(ORDERS, JSON, "ord-1", original);
        assertThat(single.topic()).isEqualTo("orders");
        assertThat(single.payload()).isEqualTo(original);
        assertThat(single.payload()).isNotSameAs(original);

        List<Order> batch = List.of(new Order("a", 10), new Order("b", 20));
        TestTask<List<Order>> listTask = TestTask.encoded(BATCH_ORDERS, JSON, "batch-1", batch);
        assertThat(listTask.topic()).isEqualTo("batch-orders");
        assertThat(listTask.payload()).containsExactlyElementsOf(batch);
    }

    @Test
    void fallsBackToBuiltInCodecsAndPreservesNullPayloads() {
        byte[] raw = new byte[] { 1, 2, 3 };
        TestTask<byte[]> bytesTask = TestTask.encoded(RAW_BYTES, JSON, "bin-1", raw);
        assertThat(bytesTask.payload()).containsExactly(1, 2, 3);
        assertThat(bytesTask.payload()).isNotSameAs(raw);

        TestTask<Order> nullTask = TestTask.encoded(ORDERS, JSON, "ord-null", null);
        assertThat(nullTask.payload()).isNull();
    }

    @Test
    void surfacesCodecFailuresAndMissingCodecs() {
        assertThatThrownBy(() -> TestTask.encoded(BROKEN, JSON, "bad-1", new Unserializable("x")))
            .isInstanceOf(RuntimeException.class);

        PayloadCodecs empty = type -> null;
        assertThatIllegalStateException()
            .isThrownBy(() -> TestTask.encoded(ORDERS, empty, "ord-1", new Order("1", 1)))
            .withMessageContaining("No PayloadCodec registered");
    }

    @Test
    void aTaskCanBeTheLastOfABatchOrARevivedOne() {
        BatchSummary summary = new BatchSummary(7, "import", 3, 2, 1, 0, 0, 0);
        TestTask<String> task = TestTask.of("done", "x").withLineage(1L, 2L)
            .withBatchSummary(summary).withScheduledFor(Instant.EPOCH).withBatchId(8L).withRevivedFrom(9L).withFailures(1);

        assertThat(task.batchSummary()).isEqualTo(summary);
        assertThat(task.scheduledFor()).isEqualTo(Instant.EPOCH);
        assertThat(task.batchId()).isEqualTo(8);
        assertThat(task.revivedFrom()).isEqualTo(9);
        assertThat(task.parentId()).isEqualTo(1);
        assertThat(task.rootId()).isEqualTo(2);
        assertThat(TestTask.of("other", "x").batchSummary()).isNull();
    }

    /** Codecs that know only one topic, as for a topic whose payloads are encrypted, and only read what has their content type. */
    private static PayloadCodecs onlyOrders() {
        PayloadCodec<Order> orders = new PayloadCodec<>() {
            @Override
            public String contentType() {
                return "text/order";
            }

            @Override
            public byte[] encode(Order order) {
                return (order.id() + ":" + order.cents()).getBytes(StandardCharsets.UTF_8);
            }

            @Override
            public Order decode(byte[] bytes) {
                throw new IllegalStateException("The engine gives the content type too");
            }

            @Override
            public Order decode(byte[] bytes, String contentType) {
                String[] parts = new String(bytes, StandardCharsets.UTF_8).split(":", 2);
                return new Order(parts[0], Integer.parseInt(parts[1]));
            }
        };
        return new PayloadCodecs() {
            @Override
            public @Nullable PayloadCodec<?> codecFor(TypeRef<?> type) {
                return null;
            }

            @Override
            public @Nullable PayloadCodec<?> codecFor(String topic, TypeRef<?> type) {
                return topic.equals("orders") && type.equals(ORDERS.payloadType()) ? orders : null;
            }
        };
    }

    @Test
    void usesTheCodecOfTheTopic() {
        PayloadCodecs codecs = onlyOrders();
        assertThat(TestTask.encoded(ORDERS, codecs, "o-1", new Order("a", 5)).payload()).isEqualTo(new Order("a", 5));
        assertThatIllegalStateException().isThrownBy(() -> TestTask.encoded(BATCH_ORDERS, codecs, "o-1", List.of()));
    }

    @Test
    void aStepGivesWhatItsCodecReadsBack() throws Exception {
        TestTask<Order> task = TestTask.of(ORDERS, "o-1", new Order("a", 5)).withCodecs(JSON);
        assertThat(task.once("price", Order.class, () -> new Order("b", 7))).isEqualTo(new Order("b", 7));
        assertThat(task.once("price", Order.class, () -> new Order("c", 9))).isEqualTo(new Order("b", 7));
        assertThatThrownBy(() -> task.once("broken", Unserializable.class, () -> new Unserializable("x")))
            .as("The engine could not store it or read it back").isInstanceOf(RuntimeException.class);
        assertThat(task.onceResults()).containsOnlyKeys("price");
        TestTask<Order> encoded = TestTask.encoded(ORDERS, onlyOrders(), "o-1", new Order("a", 5));
        assertThatIllegalStateException().as("The engine needs a codec too, and asks before the step runs")
            .isThrownBy(() -> encoded.once("sum", Integer.class, () -> fail("ran"))).withMessageContaining("Integer");

        TestTask<Order> plain = TestTask.of(ORDERS, "o-1", new Order("a", 5));
        Unserializable kept = new Unserializable("x");
        assertThat(plain.once("step", Unserializable.class, () -> kept)).isSameAs(kept);
        assertThat(plain.onceResults()).as("No codec to try").containsEntry("step", Optional.of(kept));
    }
}
