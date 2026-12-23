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
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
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

        try (KafkaSource<String, String> source = KafkaSource.of(topic, () -> mock)) {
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
    void aConsumerThatFailsIsClosedAndReplaced() throws Exception {
        List<MockConsumer<String, String>> made = new ArrayList<>();
        try (KafkaSource<String, String> source = KafkaSource.of("orders", () -> {
            MockConsumer<String, String> consumer = mock("orders");
            if (made.isEmpty()) {
                consumer.setPollException(new KafkaException("broken"));
            }
            made.add(consumer);
            return consumer;
        })) {
            source.open();
            assertThatThrownBy(() -> source.read("0", 0L, 10)).hasMessage("broken");
            assertThat(made.getFirst().closed()).isTrue();
            assertThat(source.partitions()).containsExactly("0");
            assertThat(made).hasSize(2);
        }
        assertThat(made.getLast().closed()).isTrue();
    }

    @Test
    void theNextReadGoesOnWithWhatWasPolledUnlessItReadsFromElsewhere() throws Exception {
        List<Long> sought = new ArrayList<>();
        AtomicInteger polls = new AtomicInteger();
        MockConsumer<String, String> mock = new MockConsumer<>("earliest") {
            @Override
            public synchronized void seek(TopicPartition partition, long offset) {
                super.seek(partition, offset);
                sought.add(offset);
            }

            @Override
            public synchronized ConsumerRecords<String, String> poll(Duration timeout) {
                polls.incrementAndGet();
                for (long offset = sought.getLast(); offset < 5; offset++) {
                    addRecord(new ConsumerRecord<>("orders", 0, offset, "k", "v" + offset));
                }
                return super.poll(timeout);
            }
        };
        TopicPartition tp = new TopicPartition("orders", 0);
        mock.updatePartitions("orders", List.of(new PartitionInfo("orders", 0, null, null, null)));
        mock.updateBeginningOffsets(Map.of(tp, 0L));
        mock.updateEndOffsets(Map.of(tp, 5L));
        try (KafkaSource<String, String> source = KafkaSource.of("orders", () -> mock)) {
            source.open();
            assertThat(values(source.read("0", 0L, 2))).containsExactly("v0", "v1");
            assertThat(source.behind("0", 2L)).isEqualTo(3);
            Page<ConsumerRecord<String, String>, Long> second = source.read("0", 2L, 2);
            assertThat(values(second)).containsExactly("v2", "v3");
            assertThat(second.more()).isTrue();
            assertThat(polls).hasValue(1);

            // The page didn't commit, so it is read again.
            assertThat(values(source.read("0", 2L, 10))).containsExactly("v2", "v3", "v4");
            assertThat(polls).hasValue(2);
            assertThat(sought).containsExactly(0L, 2L);
        }
    }

    private static List<String> values(Page<ConsumerRecord<String, String>, Long> page) {
        return page.entries().stream().map(ConsumerRecord::value).toList();
    }

    @Test
    void keepsNoMoreIdleConsumersThanAllowed() throws Exception {
        List<MockConsumer<String, String>> made = Collections.synchronizedList(new ArrayList<>());
        int readers = 6;
        CountDownLatch allIn = new CountDownLatch(readers);
        KafkaSource<String, String> source = KafkaSource.<String, String>of("orders", () -> {
            MockConsumer<String, String> consumer = mock("orders");
            made.add(consumer);
            allIn.countDown();
            try {
                allIn.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return consumer;
        }).maxIdleConsumers(2);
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
            public synchronized ConsumerRecords<String, String> poll(Duration timeout) {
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

        try (KafkaSource<String, String> source = KafkaSource.<String, String>of(topic, () -> mock)
                .pollTimeout(Duration.ofMillis(100))) {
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
    void aBackwardReadFetchesOnceForSeveralPagesAndFailsRatherThanSkipWhatIsLate() throws Exception {
        TopicPartition tp = new TopicPartition("orders", 0);
        AtomicInteger arrived = new AtomicInteger(2);
        AtomicInteger seeks = new AtomicInteger();
        KafkaSource<String, String> source = KafkaSource.<String, String>of("orders", () -> {
            MockConsumer<String, String> mock = new MockConsumer<>("earliest") {
                @Override
                public synchronized void seek(TopicPartition partition, long offset) {
                    super.seek(partition, offset);
                    seeks.incrementAndGet();
                    for (long at = offset; at < arrived.get(); at++) {
                        addRecord(new ConsumerRecord<>("orders", 0, at, "k", "v" + at));
                    }
                }
            };
            mock.updateBeginningOffsets(Map.of(tp, 0L));
            mock.updateEndOffsets(Map.of(tp, 5L));
            return mock;
        }).pollTimeout(Duration.ofMillis(20));
        source.open();
        assertThatThrownBy(() -> source.readBackward("0", 5L, 2)).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before offset 5");

        arrived.set(5);
        seeks.set(0);
        List<String> values = new ArrayList<>();
        Page<ConsumerRecord<String, String>, Long> page = Page.of(List.of(), 5L, true);
        while (page.more()) {
            page = source.readBackward("0", page.next(), 2);
            page.entries().forEach(entry -> values.add(entry.value()));
        }
        assertThat(values).containsExactly("v4", "v3", "v2", "v1", "v0");
        assertThat(seeks).hasValue(1);
        source.close();
    }

    @Test
    void aBackwardReadDownToWhereAForwardReadStoppedSkipsNothing() throws Exception {
        TopicPartition tp = new TopicPartition("orders", 0);
        KafkaSource<String, String> source = KafkaSource.<String, String>of("orders", () -> {
            MockConsumer<String, String> mock = new MockConsumer<>("earliest") {
                @Override
                public synchronized void seek(TopicPartition partition, long offset) {
                    super.seek(partition, offset);
                    for (long at = offset; at < 5; at++) {
                        addRecord(new ConsumerRecord<>("orders", 0, at, "k", "v" + at));
                    }
                }
            };
            mock.updateBeginningOffsets(Map.of(tp, 0L));
            mock.updateEndOffsets(Map.of(tp, 5L));
            return mock;
        }).pollTimeout(Duration.ofMillis(20));
        source.open();
        assertThat(source.read("0", 0L, 2).next()).isEqualTo(2); // its consumer has read ahead to the end
        assertThat(source.readBackward("0", 5L, 2L, 10).entries()).extracting(ConsumerRecord::value).containsExactly("v4", "v3", "v2");
        source.close();
    }

    @Test
    void suppliedDeserializersBelongToOneConsumerEach() {
        List<Closable> keys = new ArrayList<>();
        KafkaSource<String, String> source = KafkaSource.<String, String>of("orders", NOWHERE, () -> {
            keys.add(new Closable());
            return keys.getLast();
        }, Closable::new).requestTimeout(Duration.ofMillis(50));
        source.open();
        assertThatThrownBy(source::partitions).isInstanceOf(TimeoutException.class);
        assertThatThrownBy(source::partitions).isInstanceOf(TimeoutException.class);
        assertThat(keys).hasSize(2).allMatch(key -> key.closes.get() == 1);
        source.close();
    }
}
