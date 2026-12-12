package io.github.khopland.varde.feed.kafka;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Kafka topic as a feed: each of its partitions is read by one node at a time, from an offset
 * varde keeps and moves in the commit that pushes what was read. Kafka's consumer groups and
 * committed offsets aren't used; partitions are assigned and sought directly.
 *
 * <pre>{@code
 * KafkaSource<String, String> orders = KafkaSource.builder("orders",
 *         Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092"),
 *         new StringDeserializer(), new StringDeserializer())
 *     .build();
 * Feeds.of(Feed.builder("orders", orders)
 *     .into(ORDERS, record -> Creation.of(record.key(), record.value()))
 *     .build());
 * }</pre>
 *
 * <p>The feed's partitions are the topic's, named by number ({@code "0"}, {@code "1"}, ...), and
 * partitions added to the topic are picked up by the feed's keeper. A cursor is the offset of the
 * next record to read, so operators can seek to an offset, to the end, or to a time, and replay
 * part of a partition. How far a partition is behind is its end offset less the cursor, shown in
 * the {@code feeds} view and the feed metrics.
 *
 * <p>A node keeps a few consumers, made as reads need them and closed when the engine stops; each
 * read takes one, assigns it the partition, seeks to the cursor and polls. An offset that is no
 * longer in the log, because retention deleted it, is read from wherever the consumer's {@code
 * auto.offset.reset} says: the earliest record unless set otherwise ({@code none} makes such reads
 * fail until an operator seeks).
 *
 * @param <K> the records' keys
 * @param <V> the records' values
 */
public final class KafkaSource<K, V> implements CursorSource<ConsumerRecord<K, V>, Long>, Bounded<ConsumerRecord<K, V>, Long>,
    TimeSeekable<Long>, SeeksToLatest<Long>, Lag<Long> {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSource.class);
    private static final Duration POLL_STEP = Duration.ofMillis(50);
    private static final int FETCH_MAX_WAIT_MS = 100;

    private final String topic;
    private final Supplier<? extends Consumer<K, V>> consumers;
    private final Duration pollTimeout;
    private final Duration requestTimeout;
    private final Deque<Consumer<K, V>> idle = new ArrayDeque<>();
    private int opened;

    private KafkaSource(Builder<K, V> builder) {
        this.topic = builder.topic;
        this.consumers = builder.consumers;
        this.pollTimeout = builder.pollTimeout;
        this.requestTimeout = builder.requestTimeout;
    }

    /**
     * Starts a source for a topic, with consumers made from this configuration: at least {@code
     * bootstrap.servers}. Auto commit is turned off; {@code auto.offset.reset} is {@code
     * earliest} and {@code fetch.max.wait.ms} 100 unless given, since varde waits between reads
     * itself; a {@code group.id} is not needed.
     */
    public static <K, V> Builder<K, V> builder(String topic, Map<String, ?> config, Deserializer<K> keys, Deserializer<V> values) {
        Objects.requireNonNull(keys, "keys");
        Objects.requireNonNull(values, "values");
        Map<String, Object> consumerConfig = new HashMap<>(Objects.requireNonNull(config, "config"));
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerConfig.putIfAbsent(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, FETCH_MAX_WAIT_MS);
        Map<String, Object> copy = Map.copyOf(consumerConfig);
        return new Builder<>(topic, () -> new KafkaConsumer<>(copy, keys, values));
    }

    /**
     * Starts a source for a topic, with consumers from this supplier, for a consumer set up in a
     * way of your own. It must not commit offsets or subscribe: the source assigns and seeks.
     */
    public static <K, V> Builder<K, V> builder(String topic, Supplier<? extends Consumer<K, V>> consumers) {
        return new Builder<>(topic, consumers);
    }

    /** The topic. */
    public String topic() {
        return topic;
    }

    /** {@code Kafka topic <name>}. */
    @Override
    public String description() {
        return "Kafka topic " + topic;
    }

    @Override
    public synchronized void open() {
        opened++;
    }

    /** Closes the consumers once every engine that opened the source has closed it. */
    @Override
    public void close() {
        List<Consumer<K, V>> closing;
        synchronized (this) {
            if (opened == 0 || --opened > 0) {
                return;
            }
            closing = List.copyOf(idle);
            idle.clear();
        }
        closing.forEach(this::closeQuietly);
    }

    /** The topic's partitions, by number. */
    @Override
    public List<String> partitions() throws Exception {
        return use(consumer -> {
            List<PartitionInfo> infos = consumer.partitionsFor(topic, requestTimeout);
            if (infos == null || infos.isEmpty()) {
                throw new IllegalStateException("Kafka has no partitions for topic " + topic);
            }
            return infos.stream().map(PartitionInfo::partition).sorted().map(String::valueOf).toList();
        });
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    /** The partition's earliest offset still in the log. */
    @Override
    public Long beginning(String partition) throws Exception {
        TopicPartition tp = partition(partition);
        return use(consumer -> offset(consumer.beginningOffsets(List.of(tp), requestTimeout), tp));
    }

    /** The offset after the partition's last record, or its last stable offset for a {@code read_committed} consumer. */
    @Override
    public Long latest(String partition) throws Exception {
        TopicPartition tp = partition(partition);
        return use(consumer -> offset(consumer.endOffsets(List.of(tp), requestTimeout), tp));
    }

    /**
     * The records after the cursor: the partition's end offset (as {@link #latest}) less the
     * cursor, or 0 past it. Transaction markers and aborted records count, so a transactional
     * topic can show a few more than a read gives.
     */
    @Override
    public long behind(String partition, Long cursor) throws Exception {
        return Math.max(0, latest(partition) - cursor);
    }

    /** The offset of the partition's first record at or after the time, from the records' timestamps. */
    @Override
    public Long at(String partition, Instant time) throws Exception {
        TopicPartition tp = partition(partition);
        return use(consumer -> {
            @Nullable OffsetAndTimestamp found = consumer.offsetsForTimes(Map.of(tp, time.toEpochMilli()), requestTimeout).get(tp);
            return found != null ? found.offset() : offset(consumer.endOffsets(List.of(tp), requestTimeout), tp);
        });
    }

    @Override
    public Long after(String partition, ConsumerRecord<K, V> entry) {
        return entry.offset() + 1;
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    /**
     * Polls the partition from the offset, until records come, the partition is known to have
     * nothing more, or the poll timeout passes. The next
     * cursor is the offset after the last record given, or the consumer's position when there
     * were none, which moves past transaction markers and aborted records.
     */
    @Override
    public Page<ConsumerRecord<K, V>, Long> read(String partition, Long cursor, int max) throws Exception {
        TopicPartition tp = partition(partition);
        return use(consumer -> {
            consumer.assign(List.of(tp));
            consumer.seek(tp, cursor);
            List<ConsumerRecord<K, V>> records = poll(consumer, tp);
            if (records.isEmpty()) {
                long position = consumer.position(tp, requestTimeout);
                return position == cursor ? Page.empty(cursor) : Page.last(List.of(), position);
            }
            boolean cut = records.size() > max;
            if (cut) {
                records = new ArrayList<>(records.subList(0, max));
            }
            long next = records.getLast().offset() + 1;
            // More when the poll gave more than a page, or the log goes on past what was fetched;
            // a lag not known yet reads again at once, and finds out.
            return Page.of(records, next, cut || consumer.currentLag(tp).orElse(1) > 0);
        });
    }

    /**
     * Polls until records come, the consumer knows the partition has nothing after the position
     * (its lag is 0), or the poll timeout passes; so a read of a partition that is caught up takes
     * one fetch, not the whole timeout.
     */
    private List<ConsumerRecord<K, V>> poll(Consumer<K, V> consumer, TopicPartition tp) {
        long deadline = System.nanoTime() + pollTimeout.toNanos();
        while (true) {
            long left = Math.max(0, deadline - System.nanoTime());
            List<ConsumerRecord<K, V>> records = consumer.poll(Duration.ofNanos(Math.min(left, POLL_STEP.toNanos()))).records(tp);
            if (!records.isEmpty()) {
                return new ArrayList<>(records);
            }
            if (consumer.currentLag(tp).orElse(1) == 0 || System.nanoTime() >= deadline) {
                return List.of();
            }
        }
    }

    private static long offset(Map<TopicPartition, Long> offsets, TopicPartition tp) {
        @Nullable Long offset = offsets.get(tp);
        if (offset == null) {
            throw new IllegalStateException("Kafka gave no offset for " + tp);
        }
        return offset;
    }

    private TopicPartition partition(String partition) {
        try {
            return new TopicPartition(topic, Integer.parseInt(partition));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Topic " + topic + " has no partition '" + partition + "'", e);
        }
    }

    @FunctionalInterface
    private interface Use<K, V, T> {
        T apply(Consumer<K, V> consumer) throws Exception;
    }

    /**
     * Runs this with a consumer of the pool, made if none is idle. A consumer that fails is
     * closed rather than given back, since a failure can leave it in any state.
     */
    private <T> T use(Use<K, V, T> use) throws Exception {
        Consumer<K, V> consumer;
        synchronized (this) {
            if (opened == 0) {
                throw new IllegalStateException(this + " isn't open");
            }
            consumer = idle.pollFirst();
        }
        if (consumer == null) {
            consumer = Objects.requireNonNull(consumers.get(), "consumer");
        }
        T result;
        try {
            result = use.apply(consumer);
        } catch (Exception | Error e) {
            closeQuietly(consumer);
            throw e;
        }
        consumer.unsubscribe();
        boolean kept;
        synchronized (this) {
            kept = opened > 0;
            if (kept) {
                idle.addFirst(consumer);
            }
        }
        if (!kept) {
            closeQuietly(consumer);
        }
        return result;
    }

    private void closeQuietly(Consumer<K, V> consumer) {
        try {
            consumer.close(CloseOptions.timeout(requestTimeout));
        } catch (RuntimeException e) {
            LOGGER.warn("Closing a consumer of topic {} failed", topic, e);
        }
    }

    @Override
    public String toString() {
        return "KafkaSource[" + topic + "]";
    }

    /**
     * Sets up a {@link KafkaSource}.
     *
     * @param <K> the records' keys
     * @param <V> the records' values
     */
    public static final class Builder<K, V> {

        private final String topic;
        private final Supplier<? extends Consumer<K, V>> consumers;
        private Duration pollTimeout = Duration.ofSeconds(1);
        private Duration requestTimeout = Duration.ofSeconds(30);

        private Builder(String topic, Supplier<? extends Consumer<K, V>> consumers) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.consumers = Objects.requireNonNull(consumers, "consumers");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("A topic is named");
            }
        }

        /** The longest a read waits for records while it can't tell whether there are any: one second unless set. */
        public Builder<K, V> pollTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("A poll timeout isn't negative: " + timeout);
            }
            this.pollTimeout = timeout;
            return this;
        }

        /** How long a call for partitions, offsets or a position may take before it fails: 30 seconds unless set. */
        public Builder<K, V> requestTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("A request timeout is positive: " + timeout);
            }
            this.requestTimeout = timeout;
            return this;
        }

        /** The source. */
        public KafkaSource<K, V> build() {
            return new KafkaSource<>(this);
        }
    }
}
