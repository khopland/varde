package io.github.khopland.varde.feed.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedSink;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;

/**
 * Sends the events of a published feed to a Kafka topic:
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class, out -> out.to("kafka", KafkaSink.topic("orders", "kafka:9092")));
 * }</pre>
 *
 * <p>A record's key is the event's key, so Kafka keeps one key's events in one partition, in order. Its
 * value is the event as the engine's payload codec wrote it (JSON with the Spring Boot starter) unless
 * {@link Builder#value} says otherwise, and its timestamp is when the event was appended. The headers
 * {@value #EVENT_ID_HEADER} and {@value #POSITION_HEADER} hold {@link FeedEvent#id()} and
 * {@link FeedEvent#position()} as text.
 *
 * <p>Delivery is at least once: after a failure or a crash, events Kafka already has can be sent again.
 * Consumers that mind drop repeats by event id, and then see each key's events in order. For that the sink
 * throws its producer away after a failure, with the records still queued in it. It can't do so with a
 * producer of the application's: there, records behind a failed one may reach Kafka before that one does.
 *
 * @param <E> event type
 */
public final class KafkaSink<E> implements FeedSink<E> {

    /** Header with the event's id, the same each time the event is sent. */
    public static final String EVENT_ID_HEADER = "varde-event-id";
    /** Header with the event's position in the published feed. */
    public static final String POSITION_HEADER = "varde-event-position";

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final String topic;
    private final Supplier<? extends Producer<String, byte[]>> producers;
    private final boolean ownsProducer;
    private final Function<FeedEvent<E>, byte[]> value;
    private @Nullable Producer<String, byte[]> producer;

    private KafkaSink(Builder<E> builder) {
        this.topic = builder.topic;
        this.producers = builder.producers;
        this.ownsProducer = builder.ownsProducer;
        this.value = builder.value;
    }

    /** Sends to {@code topic} with a producer of its own. */
    public static <E> KafkaSink<E> topic(String topic, String bootstrapServers) {
        return topic(topic, Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Objects.requireNonNull(bootstrapServers, "bootstrapServers")));
    }

    /** Sends to {@code topic} with a producer of its own, made from {@code config}. */
    public static <E> KafkaSink<E> topic(String topic, Map<String, ?> config) {
        return KafkaSink.<E>builder(topic, config).build();
    }

    /** Sends to {@code topic} with the application's {@code producer}, which the sink never closes. */
    public static <E> KafkaSink<E> topic(String topic, Producer<String, byte[]> producer) {
        return KafkaSink.<E>builder(topic, producer).build();
    }

    /** Starts a sink with a producer of its own, made from {@code config} on the first send and closed with the feeds. */
    public static <E> Builder<E> builder(String topic, Map<String, ?> config) {
        Map<String, Object> copy = Map.copyOf(Objects.requireNonNull(config, "config"));
        return new Builder<>(topic, () -> new KafkaProducer<>(copy, new StringSerializer(), new ByteArraySerializer()), true);
    }

    /** Starts a sink with the application's {@code producer}, which the sink never closes. */
    public static <E> Builder<E> builder(String topic, Producer<String, byte[]> producer) {
        Objects.requireNonNull(producer, "producer");
        return new Builder<>(topic, () -> producer, false);
    }

    /** Sends every event, then waits until Kafka has acknowledged them all. */
    @Override
    public void send(List<FeedEvent<E>> events) throws Exception {
        Producer<String, byte[]> to = producer();
        AtomicReference<@Nullable Failure> first = new AtomicReference<>();
        List<Future<RecordMetadata>> sent = new ArrayList<>(events.size());
        try {
            for (FeedEvent<E> event : events) {
                if (first.get() != null) {
                    break;
                }
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                    topic, null, event.appendedAt().toEpochMilli(), event.key(), value.apply(event));
                record.headers()
                    .add(EVENT_ID_HEADER, event.id().toString().getBytes(StandardCharsets.UTF_8))
                    .add(POSITION_HEADER, Long.toString(event.position()).getBytes(StandardCharsets.UTF_8));
                sent.add(to.send(record, (_, error) -> {
                    if (error != null && first.compareAndSet(null, new Failure(event.position(), error))) {
                        abandon(to); // from this callback, so that nothing queued behind the event is sent before it
                    }
                }));
            }
            to.flush();
            for (Future<RecordMetadata> future : sent) {
                future.get();
            }
        } catch (Exception e) {
            abandon(to);
            if (first.get() == null) {
                throw e;
            }
        }
        Failure failure = first.get();
        if (failure != null) {
            throw new IllegalStateException("Kafka topic " + topic + " did not take event "
                + failure.position() + ": " + failure.error(), failure.error());
        }
    }

    private record Failure(long position, Exception error) {}

    /** Closes the sink's own producer without sending what it has queued. The next send makes a new one. */
    @SuppressWarnings("ReferenceEquality")
    private void abandon(Producer<String, byte[]> failed) {
        if (!ownsProducer) {
            return;
        }
        synchronized (this) {
            if (producer == failed) {
                producer = null;
            }
        }
        failed.close(Duration.ZERO);
    }

    private synchronized Producer<String, byte[]> producer() {
        Producer<String, byte[]> current = producer;
        if (current == null) {
            current = producers.get();
            producer = current;
        }
        return current;
    }

    @Override
    public void close() {
        Producer<String, byte[]> closing;
        synchronized (this) {
            closing = producer;
            producer = null;
        }
        if (ownsProducer && closing != null) {
            closing.close(CLOSE_TIMEOUT);
        }
    }

    /** Configures a {@link KafkaSink}. */
    public static final class Builder<E> {

        private final String topic;
        private final Supplier<? extends Producer<String, byte[]>> producers;
        private final boolean ownsProducer;
        private Function<FeedEvent<E>, byte[]> value = FeedEvent::encoded;

        Builder(String topic, Supplier<? extends Producer<String, byte[]>> producers, boolean ownsProducer) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.producers = producers;
            this.ownsProducer = ownsProducer;
        }

        /**
         * Writes record values, for consumers that expect something else than the engine's payload
         * codec writes: another format, or plain JSON when the codec compresses or encrypts.
         */
        public Builder<E> value(Function<FeedEvent<E>, byte[]> value) {
            this.value = Objects.requireNonNull(value, "value");
            return this;
        }

        public KafkaSink<E> build() {
            return new KafkaSink<>(this);
        }
    }
}
