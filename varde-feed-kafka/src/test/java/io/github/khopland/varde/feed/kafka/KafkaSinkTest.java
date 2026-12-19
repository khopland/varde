package io.github.khopland.varde.feed.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import io.github.khopland.varde.feed.FeedEvent;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaSinkTest {

    private static final Instant APPENDED = Instant.parse("2026-12-17T10:00:00Z");

    @Test
    void sendsKeyValueTimeAndHeadersInOrder() throws Exception {
        MockProducer<String, byte[]> producer = producer(true);
        KafkaSink<String> sink = KafkaSink.topic("orders", producer);
        FeedEvent<String> first = event(1, "order-1", "paid");
        sink.send(List.of(first, event(2, null, "shipped")));

        assertThat(producer.history()).extracting(KafkaSinkTest::text).containsExactly("paid", "shipped");
        ProducerRecord<String, byte[]> record = producer.history().getFirst();
        assertThat(record.topic()).isEqualTo("orders");
        assertThat(record.key()).isEqualTo("order-1");
        assertThat(record.timestamp()).isEqualTo(APPENDED.toEpochMilli());
        assertThat(record.headers().lastHeader(KafkaSink.EVENT_ID_HEADER).value())
            .asString(StandardCharsets.UTF_8).isEqualTo(first.id().toString());
        assertThat(record.headers().lastHeader(KafkaSink.POSITION_HEADER).value())
            .asString(StandardCharsets.UTF_8).isEqualTo("1");
        assertThat(producer.history().get(1).key()).isNull();

        sink.close();
        assertThat(producer.closed()).as("the application's producer stays open").isFalse();
    }

    @Test
    void valueCanBeWrittenDifferently() throws Exception {
        MockProducer<String, byte[]> producer = producer(true);
        KafkaSink.<String>builder("orders", producer)
            .value(event -> event.value().toUpperCase(java.util.Locale.ROOT).getBytes(StandardCharsets.UTF_8))
            .build()
            .send(List.of(event(1, "k", "paid")));
        assertThat(text(producer.history().getFirst())).isEqualTo("PAID");
    }

    @Test
    void waitsForKafkaAndFailsIfAnyEventWasRefused() throws Exception {
        MockProducer<String, byte[]> producer = new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized void flush() {
                completeNext();
                errorNext(new RecordTooLargeException("too large"));
            }
        };
        KafkaSink<String> sink = KafkaSink.topic("orders", producer);
        assertThatThrownBy(() -> sink.send(List.of(event(7, "k", "a"), event(8, "k", "b"))))
            .hasMessageContaining("Kafka topic orders did not take event 8")
            .hasCauseInstanceOf(RecordTooLargeException.class);

        MockProducer<String, byte[]> silent = new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer()) {
            @Override
            public synchronized void flush() {}
        };
        CompletableFuture<Void> sending = CompletableFuture.runAsync(() -> {
            try {
                KafkaSink.<String>topic("orders", silent).send(List.of(event(1, "k", "a")));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(100);
        assertThat(sending).isNotDone();
        silent.completeNext();
        sending.join();
    }

    @Test
    void afterAFailureItsOwnProducerIsReplacedSoThatNothingQueuedOvertakesTheFailedEvent() throws Exception {
        List<MockProducer<String, byte[]>> made = new ArrayList<>();
        KafkaSink<String> sink = new KafkaSink.Builder<String>("orders", () -> {
            boolean first = made.isEmpty();
            MockProducer<String, byte[]> producer = new MockProducer<>(
                    !first, null, new StringSerializer(), new ByteArraySerializer()) {
                @Override
                public synchronized void flush() {
                    if (first) {
                        errorNext(new TimeoutException("expired"));
                        assertThat(closed()).as("closed by the time the next record could be sent").isTrue();
                        errorNext(new KafkaException("Producer is closed forcefully."));
                    }
                }
            };
            made.add(producer);
            return producer;
        }, true).build();
        List<FeedEvent<String>> events = List.of(event(1, "k", "a"), event(2, "k", "b"));
        assertThatThrownBy(() -> sink.send(events))
            .hasMessageContaining("did not take event 1").hasCauseInstanceOf(TimeoutException.class);

        sink.send(events);
        assertThat(made).hasSize(2);
        assertThat(made.get(1).history()).extracting(KafkaSinkTest::text).containsExactly("a", "b");
        sink.close();
        assertThat(made.get(1).closed()).isTrue();
    }

    private static MockProducer<String, byte[]> producer(boolean autoComplete) {
        return new MockProducer<>(autoComplete, null, new StringSerializer(), new ByteArraySerializer());
    }

    private static String text(ProducerRecord<String, byte[]> record) {
        return new String(record.value(), StandardCharsets.UTF_8);
    }

    private static FeedEvent<String> event(long position, String key, String value) {
        return new FeedEvent<>("order-events", position, UUID.randomUUID(), key, value, "text",
            value.getBytes(StandardCharsets.UTF_8), APPENDED, APPENDED.plusSeconds(1));
    }
}
