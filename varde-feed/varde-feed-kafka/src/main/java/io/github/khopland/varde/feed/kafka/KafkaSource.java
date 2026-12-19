package io.github.khopland.varde.feed.kafka;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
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
 *         StringDeserializer::new, StringDeserializer::new)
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
 * <p>A node keeps a few consumers, made as reads need them and closed when the engine stops, or when
 * more than {@linkplain Builder#maxIdleConsumers so many} are idle; each read takes one, assigns it the partition, seeks to the cursor and polls. An offset that is no
 * longer in the log, because retention deleted it, is read from wherever the consumer's {@code
 * auto.offset.reset} says: the earliest record unless set otherwise ({@code none} makes such reads
 * fail until an operator seeks).
 *
 * @param <K> the records' keys
 * @param <V> the records' values
 */
public final class KafkaSource<K, V> implements ReverseCursorSource<ConsumerRecord<K, V>, Long>, Bounded<ConsumerRecord<K, V>, Long>,
    TimeSeekable<Long>, Lag<Long> {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSource.class);
    private static final Duration POLL_STEP = Duration.ofMillis(50);
    private static final int FETCH_MAX_WAIT_MS = 100;
    private static final int DEFAULT_MAX_IDLE = 8;
    /** The size of a consumer that polls as many records at a time as it was set up to, not as a read asks for. */
    private static final int OWN_SIZE = 0;

    private final String topic;
    private final Consumers<K, V> consumers;
    private final Duration pollTimeout;
    private final Duration requestTimeout;
    private final int maxIdle;
    /** The consumers no read uses, the last used first. */
    private final Deque<Pooled<K, V>> idle = new ArrayDeque<>();
    private int opened;
    private int inUse;

    private KafkaSource(Builder<K, V> builder) {
        this.topic = builder.topic;
        this.consumers = builder.consumers;
        this.pollTimeout = builder.pollTimeout;
        this.requestTimeout = builder.requestTimeout;
        this.maxIdle = builder.maxIdle;
    }

    /** Makes the source's consumers. */
    private interface Consumers<K, V> {

        /** A consumer polling at most {@code size} records at a time, if {@link #sized}. */
        Consumer<K, V> create(int size);

        /** Whether consumers are made for the size of the reads they serve. */
        boolean sized();

        /** The source is closed, and all of its consumers are. */
        default void closed() {
        }
    }

    private record Pooled<K, V>(Consumer<K, V> consumer, int size) {
    }

    /**
     * Starts a source for a topic, with consumers made from this configuration: at least {@code
     * bootstrap.servers}. Auto commit is turned off; {@code auto.offset.reset} is {@code
     * earliest} and {@code fetch.max.wait.ms} 100 unless given, since varde waits between reads
     * itself; a {@code group.id} is not needed. {@code max.poll.records} is the feed's page size
     * unless given.
     *
     * <p>All the source's consumers use these two deserializers, at the same time, and they are closed
     * when the source is. Give {@linkplain #builder(String, Map, Supplier, Supplier) suppliers} for ones
     * that aren't thread-safe, or a source that is opened again.
     */
    public static <K, V> Builder<K, V> builder(String topic, Map<String, ?> config, Deserializer<K> keys, Deserializer<V> values) {
        Objects.requireNonNull(keys, "keys");
        Objects.requireNonNull(values, "values");
        return configured(topic, config, () -> new Shared<>(keys), () -> new Shared<>(values), () -> {
            Utils.closeQuietly(keys, "key deserializer");
            Utils.closeQuietly(values, "value deserializer");
        });
    }

    /**
     * Starts a source as {@link #builder(String, Map, Deserializer, Deserializer)} does, with
     * deserializers of its own for each consumer, closed with it.
     */
    public static <K, V> Builder<K, V> builder(
        String topic, Map<String, ?> config, Supplier<? extends Deserializer<K>> keys, Supplier<? extends Deserializer<V>> values
    ) {
        return configured(topic, config, Objects.requireNonNull(keys, "keys"), Objects.requireNonNull(values, "values"), () -> {
        });
    }

    private static <K, V> Builder<K, V> configured(
        String topic, Map<String, ?> config, Supplier<? extends Deserializer<K>> keys, Supplier<? extends Deserializer<V>> values, Runnable closed
    ) {
        Map<String, Object> given = Map.copyOf(Objects.requireNonNull(config, "config"));
        return new Builder<>(topic, new Consumers<>() {
            @Override
            public Consumer<K, V> create(int size) {
                return new KafkaConsumer<>(consumerConfig(given, size), keys.get(), values.get());
            }

            @Override
            public boolean sized() {
                return !given.containsKey(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);
            }

            @Override
            public void closed() {
                closed.run();
            }
        });
    }

    /** What a consumer polling {@code size} records at a time is made from, {@link #OWN_SIZE} for Kafka's default. */
    static Map<String, Object> consumerConfig(Map<String, ?> given, int size) {
        Map<String, Object> config = new HashMap<>(given);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.putIfAbsent(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, FETCH_MAX_WAIT_MS);
        if (size != OWN_SIZE) {
            config.putIfAbsent(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, size);
        }
        return config;
    }

    /** A deserializer several consumers use, so one of them closing doesn't close it for the others. */
    static final class Shared<T> implements Deserializer<T> {

        private final Deserializer<T> deserializer;

        Shared(Deserializer<T> deserializer) {
            this.deserializer = deserializer;
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            deserializer.configure(configs, isKey);
        }

        @Override
        public T deserialize(String topic, byte[] data) {
            return deserializer.deserialize(topic, data);
        }

        @Override
        public T deserialize(String topic, Headers headers, byte[] data) {
            return deserializer.deserialize(topic, headers, data);
        }

        @Override
        public T deserialize(String topic, Headers headers, ByteBuffer data) {
            return deserializer.deserialize(topic, headers, data);
        }

        @Override
        public void close() {
            // The source closes it, once no consumer uses it.
        }
    }

    /**
     * Starts a source for a topic, with consumers from this supplier, for a consumer set up in a
     * way of your own. It must not commit offsets or subscribe: the source assigns and seeks. Set its
     * {@code max.poll.records} to the feed's page size: what it polls beyond a page is fetched again.
     */
    public static <K, V> Builder<K, V> builder(String topic, Supplier<? extends Consumer<K, V>> consumers) {
        Objects.requireNonNull(consumers, "consumers");
        return new Builder<>(topic, new Consumers<>() {
            @Override
            public Consumer<K, V> create(int size) {
                return consumers.get();
            }

            @Override
            public boolean sized() {
                return false;
            }
        });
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
        List<Pooled<K, V>> closing;
        boolean last;
        synchronized (this) {
            if (opened == 0 || --opened > 0) {
                return;
            }
            closing = List.copyOf(idle);
            idle.clear();
            last = inUse == 0;
        }
        closing.forEach(this::closeQuietly);
        if (last) {
            consumers.closed();
        }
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
        return use(Math.max(1, max), consumer -> {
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
     * Reads up to {@code max} records strictly before {@code cursor} (exclusive), returning them
     * newest-first. Because {@link #latest} returns the partition's end offset (exclusive), a
     * {@code BACKWARD_THEN_FORWARD} pass scans every record before the starting end offset and
     * then resumes forward reading from that exact offset without gaps or duplicates.
     */
    @Override
    public Page<ConsumerRecord<K, V>, Long> readBackward(String partition, Long cursor, int max) throws Exception {
        return readBackward(partition, cursor, null, max);
    }

    @Override
    public Page<ConsumerRecord<K, V>, Long> readBackward(
        String partition,
        Long cursor,
        @Nullable Long stopAfter,
        int max
    ) throws Exception {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        if (stopAfter != null && cursor <= stopAfter) {
            return Page.empty(stopAfter);
        }
        TopicPartition tp = partition(partition);
        return use(Math.max(1, max), consumer -> {
            long earliest = offset(consumer.beginningOffsets(List.of(tp), requestTimeout), tp);
            long floor = stopAfter != null ? Math.max(earliest, stopAfter) : earliest;
            long end = Math.min(cursor, offset(consumer.endOffsets(List.of(tp), requestTimeout), tp));
            if (end <= floor) {
                return Page.empty(floor);
            }
            long from = Math.max(floor, end - max);
            consumer.assign(List.of(tp));
            consumer.seek(tp, from);
            List<ConsumerRecord<K, V>> collected = pollRange(consumer, tp, end);
            List<ConsumerRecord<K, V>> reversed = new ArrayList<>(collected.size());
            for (int i = collected.size() - 1; i >= 0; i--) {
                reversed.add(collected.get(i));
            }
            boolean more = from > floor;
            if (reversed.isEmpty()) {
                return more ? Page.of(List.of(), from, true) : Page.last(List.of(), floor);
            }
            return Page.of(reversed, from, more);
        });
    }

    private List<ConsumerRecord<K, V>> pollRange(Consumer<K, V> consumer, TopicPartition tp, long endExclusive) {
        List<ConsumerRecord<K, V>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + pollTimeout.toNanos();
        while (true) {
            long left = Math.max(0, deadline - System.nanoTime());
            List<ConsumerRecord<K, V>> batch = consumer.poll(Duration.ofNanos(Math.min(left, POLL_STEP.toNanos()))).records(tp);
            boolean reachedEnd = false;
            for (ConsumerRecord<K, V> rec : batch) {
                if (rec.offset() >= endExclusive) {
                    reachedEnd = true;
                    break;
                }
                collected.add(rec);
            }
            if (reachedEnd || consumer.position(tp, requestTimeout) >= endExclusive) {
                return collected;
            }
            if (batch.isEmpty() && (consumer.currentLag(tp).orElse(1) == 0 || System.nanoTime() >= deadline)) {
                return collected;
            }
        }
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

    /** Runs this with any consumer. */
    private <T> T use(Use<K, V, T> use) throws Exception {
        return use(OWN_SIZE, use);
    }

    /**
     * Runs this with an idle consumer that polls {@code size} records at a time, or any for {@link
     * #OWN_SIZE}, made if there is none. A consumer that fails is closed rather than given back, since a
     * failure can leave it in any state.
     */
    private <T> T use(int size, Use<K, V, T> use) throws Exception {
        int wanted = consumers.sized() ? size : OWN_SIZE;
        Pooled<K, V> pooled;
        synchronized (this) {
            if (opened == 0) {
                throw new IllegalStateException(this + " isn't open");
            }
            pooled = takeIdle(wanted);
            inUse++;
        }
        Pooled<K, V> unneeded = null;
        try {
            if (pooled == null) {
                pooled = new Pooled<>(Objects.requireNonNull(consumers.create(wanted), "consumer"), wanted);
            }
            T result;
            try {
                result = use.apply(pooled.consumer());
                pooled.consumer().unsubscribe();
            } catch (Exception | Error e) {
                unneeded = pooled;
                throw e;
            }
            unneeded = giveBack(pooled);
            return result;
        } finally {
            if (unneeded != null) {
                closeQuietly(unneeded);
            }
            boolean last;
            synchronized (this) {
                last = --inUse == 0 && opened == 0;
            }
            if (last) {
                consumers.closed();
            }
        }
    }

    private @Nullable Pooled<K, V> takeIdle(int size) {
        for (Iterator<Pooled<K, V>> each = idle.iterator(); each.hasNext(); ) {
            Pooled<K, V> pooled = each.next();
            if (size == OWN_SIZE || pooled.size() == size) {
                each.remove();
                return pooled;
            }
        }
        return null;
    }

    /** Makes a consumer idle; returns the one to close for it, if any: the one unused the longest. */
    private synchronized @Nullable Pooled<K, V> giveBack(Pooled<K, V> pooled) {
        if (opened == 0) {
            return pooled;
        }
        idle.addFirst(pooled);
        return idle.size() > maxIdle ? idle.removeLast() : null;
    }

    private void closeQuietly(Pooled<K, V> pooled) {
        try {
            pooled.consumer().close(CloseOptions.timeout(requestTimeout));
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
        private final Consumers<K, V> consumers;
        private Duration pollTimeout = Duration.ofSeconds(1);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxIdle = DEFAULT_MAX_IDLE;

        private Builder(String topic, Consumers<K, V> consumers) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.consumers = consumers;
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

        /** How many consumers are kept for the next reads while none uses them: 8 unless set. */
        public Builder<K, V> maxIdleConsumers(int consumers) {
            if (consumers < 0) {
                throw new IllegalArgumentException("At least no consumers are kept, not " + consumers);
            }
            this.maxIdle = consumers;
            return this;
        }

        /** The source. */
        public KafkaSource<K, V> build() {
            return new KafkaSource<>(this);
        }
    }
}
