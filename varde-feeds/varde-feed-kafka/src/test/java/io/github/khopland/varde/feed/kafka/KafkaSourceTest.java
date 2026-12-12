package io.github.khopland.varde.feed.kafka;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.feed.source.Page;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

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
}
