package io.github.khopland.varde.feed.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.feed.source.Page;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaSourceTest {

    @Test
    void readsPartitionsPagesLagAndLatestWithMockConsumer() throws Exception {
        String topic = "orders";
        TopicPartition tp0 = new TopicPartition(topic, 0);
        TopicPartition tp1 = new TopicPartition(topic, 1);

        MockConsumer<String, String> mock = new MockConsumer<>("earliest");
        mock.updatePartitions(topic, List.of(
            new PartitionInfo(topic, 0, null, null, null),
            new PartitionInfo(topic, 1, null, null, null)
        ));
        mock.updateBeginningOffsets(Map.of(tp0, 0L, tp1, 0L));
        mock.updateEndOffsets(Map.of(tp0, 3L, tp1, 0L));
        mock.schedulePollTask(() -> {
            mock.addRecord(new ConsumerRecord<>(topic, 0, 0L, "k0", "v0"));
            mock.addRecord(new ConsumerRecord<>(topic, 0, 1L, "k1", "v1"));
            mock.addRecord(new ConsumerRecord<>(topic, 0, 2L, "k2", "v2"));
        });

        try (KafkaSource<String, String> source = KafkaFeeds.custom(topic, () -> mock)) {
            source.open();
            assertThat(source.partitions()).containsExactly("0", "1");
            assertThat(source.beginning("0")).isEqualTo(0L);
            assertThat(source.latest("0")).isEqualTo(3L);
            assertThat(source.behind("0", 0L)).isEqualTo(3L);
            assertThat(source.behind("0", 2L)).isEqualTo(1L);

            Page<ConsumerRecord<String, String>, Long> page = source.read("0", 0L, 10);
            assertThat(page.entries()).extracting(ConsumerRecord::value).containsExactly("v0", "v1", "v2");
            assertThat(page.next()).isEqualTo(3L);
            assertThat(source.after("0", page.entries().getLast())).isEqualTo(3L);
            assertThat(source.description()).isEqualTo("Kafka topic orders");
        }
    }

    private static MockConsumer<String, String> mock(String topic) {
        TopicPartition tp = new TopicPartition(topic, 0);
        MockConsumer<String, String> mock = new MockConsumer<>("earliest");
        mock.updatePartitions(topic, List.of(new PartitionInfo(topic, 0, null, null, null)));
        mock.updateBeginningOffsets(Map.of(tp, 0L));
        mock.updateEndOffsets(Map.of(tp, 0L));
        return mock;
    }

    @Test
    void aConsumerThatCannotBeResetIsClosedAndReplaced() throws Exception {
        List<MockConsumer<String, String>> made = new ArrayList<>();
        try (KafkaSource<String, String> source = KafkaFeeds.custom("orders", () -> {
            MockConsumer<String, String> consumer = made.isEmpty() ? new MockConsumer<>("earliest") {
                @Override
                public synchronized void unsubscribe() {
                    throw new IllegalStateException("can't unsubscribe");
                }
            } : mock("orders");
            consumer.updatePartitions("orders", List.of(new PartitionInfo("orders", 0, null, null, null)));
            made.add(consumer);
            return consumer;
        })) {
            source.open();
            assertThatThrownBy(source::partitions).hasMessage("can't unsubscribe");
            assertThat(made.getFirst().closed()).isTrue();
            assertThat(source.partitions()).containsExactly("0");
            assertThat(made).hasSize(2);
        }
        assertThat(made.getLast().closed()).isTrue();
    }

    @Test
    void keepsNoMoreIdleConsumersThanAllowed() throws Exception {
        List<MockConsumer<String, String>> made = Collections.synchronizedList(new ArrayList<>());
        int readers = 6;
        CountDownLatch allIn = new CountDownLatch(readers);
        KafkaSource<String, String> source = KafkaSource.<String, String>builder("orders", () -> {
            MockConsumer<String, String> consumer = mock("orders");
            made.add(consumer);
            allIn.countDown();
            try {
                allIn.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return consumer;
        }).maxIdleConsumers(2).build();
        source.open();
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < readers; i++) {
                threads.submit(source::partitions);
            }
        }
        assertThat(made).hasSize(readers);
        assertThat(made.stream().filter(MockConsumer::closed)).hasSize(readers - 2);
        source.close();
        assertThat(made).allMatch(MockConsumer::closed);
    }

    @Test
    void consumersPollAPageAtATimeUnlessSetOtherwise() {
        assertThat(KafkaSource.consumerConfig(Map.of(), 25)).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 25)
            .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        assertThat(KafkaSource.consumerConfig(Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 7), 25))
            .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 7);
        assertThat(KafkaSource.consumerConfig(Map.of(), 0)).doesNotContainKey(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);
    }

    /** Fails if it is used after it was closed. */
    private static final class Closable implements Deserializer<String> {
        private final AtomicInteger closes = new AtomicInteger();

        @Override
        public String deserialize(String topic, byte[] data) {
            assertThat(closes).hasValue(0);
            return new String(data, StandardCharsets.UTF_8);
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }

    private static final Map<String, Object> NOWHERE = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1");

    @Test
    void sharedDeserializersAreClosedWithTheSourceNotWithAConsumer() {
        Closable keys = new Closable();
        Closable values = new Closable();
        KafkaSource<String, String> source = KafkaSource.builder("orders", NOWHERE, keys, values).requestTimeout(Duration.ofMillis(50)).build();
        source.open();
        // The call fails, for want of a broker, and the consumer is closed.
        assertThatThrownBy(source::partitions).isInstanceOf(TimeoutException.class);
        assertThat(keys.closes).hasValue(0);
        assertThat(values.closes).hasValue(0);
        source.close();
        assertThat(keys.closes).hasValue(1);
        assertThat(values.closes).hasValue(1);
    }

    @Test
    void readsBackwardNewestFirstInChunksWithoutSkippingOrDuplicating() throws Exception {
        String topic = "orders";
        TopicPartition tp0 = new TopicPartition(topic, 0);
        List<ConsumerRecord<String, String>> all = List.of(
            new ConsumerRecord<>(topic, 0, 10L, "k0", "v0"),
            new ConsumerRecord<>(topic, 0, 11L, "k1", "v1"),
            new ConsumerRecord<>(topic, 0, 12L, "k2", "v2"),
            new ConsumerRecord<>(topic, 0, 13L, "k3", "v3"),
            new ConsumerRecord<>(topic, 0, 14L, "k4", "v4")
        );

        MockConsumer<String, String> mock = new MockConsumer<>("earliest") {
            private long sought = 10L;

            @Override
            public synchronized void seek(TopicPartition partition, long offset) {
                super.seek(partition, offset);
                this.sought = offset;
            }

            @Override
            public synchronized org.apache.kafka.clients.consumer.ConsumerRecords<String, String> poll(Duration timeout) {
                for (ConsumerRecord<String, String> r : all) {
                    if (r.offset() >= sought) {
                        addRecord(r);
                    }
                }
                sought = 15L;
                return super.poll(timeout);
            }
        };
        mock.updatePartitions(topic, List.of(new PartitionInfo(topic, 0, null, null, null)));
        mock.updateBeginningOffsets(Map.of(tp0, 10L));
        mock.updateEndOffsets(Map.of(tp0, 15L));

        try (KafkaSource<String, String> source = KafkaSource.<String, String>builder(topic, () -> mock)
                .pollTimeout(Duration.ofMillis(100))
                .build()) {
            source.open();
            long latest = source.latest("0");
            assertThat(latest).isEqualTo(15L);

            Page<ConsumerRecord<String, String>, Long> p1 = source.readBackward("0", latest, 2);
            assertThat(p1.entries()).extracting(ConsumerRecord::value).containsExactly("v4", "v3");
            assertThat(p1.next()).isEqualTo(13L);
            assertThat(p1.more()).isTrue();

            Page<ConsumerRecord<String, String>, Long> p2 = source.readBackward("0", p1.next(), 2);
            assertThat(p2.entries()).extracting(ConsumerRecord::value).containsExactly("v2", "v1");
            assertThat(p2.next()).isEqualTo(11L);
            assertThat(p2.more()).isTrue();

            Page<ConsumerRecord<String, String>, Long> p3 = source.readBackward("0", p2.next(), 2);
            assertThat(p3.entries()).extracting(ConsumerRecord::value).containsExactly("v0");
            assertThat(p3.next()).isEqualTo(10L);
            assertThat(p3.more()).isFalse();

            Page<ConsumerRecord<String, String>, Long> p4 = source.readBackward("0", p3.next(), 2);
            assertThat(p4.entries()).isEmpty();
            assertThat(p4.next()).isEqualTo(10L);
            assertThat(p4.more()).isFalse();
        }
    }

    @Test
    void suppliedDeserializersBelongToOneConsumerEach() {
        List<Closable> keys = new ArrayList<>();
        KafkaSource<String, String> source = KafkaSource.<String, String>builder("orders", NOWHERE, () -> {
            keys.add(new Closable());
            return keys.getLast();
        }, Closable::new).requestTimeout(Duration.ofMillis(50)).build();
        source.open();
        assertThatThrownBy(source::partitions).isInstanceOf(TimeoutException.class);
        assertThatThrownBy(source::partitions).isInstanceOf(TimeoutException.class);
        assertThat(keys).hasSize(2).allMatch(key -> key.closes.get() == 1);
        source.close();
    }
}
