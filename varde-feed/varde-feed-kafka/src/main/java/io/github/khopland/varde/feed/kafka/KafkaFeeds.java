package io.github.khopland.varde.feed.kafka;

import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * Discoverable one-line factories for {@link KafkaSource}.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<ConsumerRecord<String, String>> {
 *     @Override public FeedSource source() {
 *         return KafkaFeeds.strings("orders", "localhost:9092");
 *     }
 *
 *     @Override public void onEntry(ConsumerRecord<String, String> rec, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, rec.key(), rec.value());
 *     }
 * }
 * }</pre>
 */
public final class KafkaFeeds {

    private KafkaFeeds() {}

    /** Reads a Kafka topic with UTF-8 string keys and values. */
    public static KafkaSource<String, String> strings(String topic, String bootstrapServers) {
        return strings(topic, Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Objects.requireNonNull(bootstrapServers, "bootstrapServers")));
    }

    /** Reads a Kafka topic with UTF-8 string keys and values and custom consumer config. */
    public static KafkaSource<String, String> strings(String topic, Map<String, ?> config) {
        return KafkaSource.builder(topic, config, new StringDeserializer(), new StringDeserializer()).build();
    }

    /** Reads a Kafka topic with UTF-8 string keys and raw {@code byte[]} values. */
    public static KafkaSource<String, byte[]> bytes(String topic, String bootstrapServers) {
        return bytes(topic, Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Objects.requireNonNull(bootstrapServers, "bootstrapServers")));
    }

    /** Reads a Kafka topic with UTF-8 string keys and raw {@code byte[]} values and custom consumer config. */
    public static KafkaSource<String, byte[]> bytes(String topic, Map<String, ?> config) {
        return KafkaSource.builder(topic, config, new StringDeserializer(), new ByteArrayDeserializer()).build();
    }

    /** Reads a Kafka topic with custom deserializers. */
    public static <K, V> KafkaSource<K, V> topic(
        String topic,
        Map<String, ?> config,
        Deserializer<K> keyDeserializer,
        Deserializer<V> valueDeserializer
    ) {
        return KafkaSource.builder(topic, config, keyDeserializer, valueDeserializer).build();
    }

    /** Reads a Kafka topic with custom deserializers and builder configuration. */
    public static <K, V> KafkaSource<K, V> topic(
        String topic,
        Map<String, ?> config,
        Deserializer<K> keyDeserializer,
        Deserializer<V> valueDeserializer,
        Consumer<KafkaSource.Builder<K, V>> configure
    ) {
        KafkaSource.Builder<K, V> b = KafkaSource.builder(topic, config, keyDeserializer, valueDeserializer);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Reads a Kafka topic using a custom consumer supplier (ideal for tests or custom interceptors). */
    public static <K, V> KafkaSource<K, V> custom(
        String topic,
        Supplier<? extends org.apache.kafka.clients.consumer.Consumer<K, V>> consumers
    ) {
        return KafkaSource.builder(topic, consumers).build();
    }
}
