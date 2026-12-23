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
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Sends the events of a published feed to a Kafka topic:
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class).to("kafka", KafkaSink.topic("orders", "kafka:9092"));
 * }</pre>
 *
 * <p>A record's key is the event's key, so Kafka keeps one key's events in one partition, in order. Its
 * value is the event as the engine's payload codec wrote it (JSON with the Spring Boot starter) unless
 * {@link #value} says otherwise, and its timestamp is when the event was appended. The headers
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
@Experimental
public final class KafkaSink<E> implements FeedSink<E> {

    /** Header with the event's id, the same each time the event is sent. */
    public static final String EVENT_ID_HEADER = "varde-event-id";
    /** Header with the event's position in the published feed. */
    public static final String POSITION_HEADER = "varde-event-position";

    private final String topic;
    private final Supplier<? extends Producer<String, byte[]>> producers;
    private final boolean ownsProducer;
    private final Function<FeedEvent<E>, byte[]> value;
    private @Nullable Producer<String, byte[]> producer;

    KafkaSink(String topic, Supplier<? extends Producer<String, byte[]>> producers, boolean ownsProducer, Function<FeedEvent<E>, byte[]> value) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.producers = producers;
        this.ownsProducer = ownsProducer;
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Sends to {@code topic} with a producer of its own. */
    public static <E> KafkaSink<E> topic(String topic, String bootstrapServers) {
        return topic(topic, Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }

    /** Sends to {@code topic} with a producer of its own, made from {@code config} on the first send and closed with the feeds. */
    public static <E> KafkaSink<E> topic(String topic, Map<String, ?> config) {
        Map<String, Object> copy = Map.copyOf(config);
        return new KafkaSink<>(topic, () -> new KafkaProducer<>(copy, new StringSerializer(), new ByteArraySerializer()), true, FeedEvent::encoded);
    }

    /** Sends to {@code topic} with the application's {@code producer}, which the sink never closes. */
    public static <E> KafkaSink<E> topic(String topic, Producer<String, byte[]> producer) {
        Objects.requireNonNull(producer, "producer");
        return new KafkaSink<>(topic, () -> producer, false, FeedEvent::encoded);
    }

    /**
     * This sink writing record values this way, for consumers that expect something else than the engine's payload
     * codec writes: another format, or plain JSON when the codec compresses or encrypts.
     */
    public KafkaSink<E> value(Function<FeedEvent<E>, byte[]> value) {
        return new KafkaSink<>(topic, producers, ownsProducer, value);
    }

    /** Sends every event, then waits until Kafka has acknowledged them all. */
    @Override
    public void send(List<FeedEvent<E>> events) throws Exception {
        Producer<String, byte[]> to = producer();
        AtomicReference<@Nullable IllegalStateException> refused = new AtomicReference<>();
        List<Future<RecordMetadata>> sent = new ArrayList<>(events.size());
        try {
            for (FeedEvent<E> event : events) {
                if (refused.get() != null) {
                    break;
                }
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                    topic, null, event.appendedAt().toEpochMilli(), event.key(), value.apply(event));
                record.headers()
                    .add(EVENT_ID_HEADER, event.id().toString().getBytes(StandardCharsets.UTF_8))
                    .add(POSITION_HEADER, Long.toString(event.position()).getBytes(StandardCharsets.UTF_8));
                sent.add(to.send(record, (_, error) -> {
                    if (error != null && refused.compareAndSet(null, new IllegalStateException("Kafka topic " + topic
                        + " did not take event " + event.position() + ": " + error, error))) {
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
            throw Objects.requireNonNullElse(refused.get(), e);
        }
    }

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
            closing.close(Duration.ofSeconds(10));
        }
    }
}
