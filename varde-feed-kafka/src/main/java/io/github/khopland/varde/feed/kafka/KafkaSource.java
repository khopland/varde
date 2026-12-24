package io.github.khopland.varde.feed.kafka;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;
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
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Kafka topic as a feed: each of its partitions is read by one node at a time, from an offset
 * varde keeps and moves in the commit that pushes what was read. Kafka's consumer groups and
 * committed offsets aren't used; partitions are assigned and sought directly.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<ConsumerRecord<String, String>> {
 *     @Override public FeedSource source() {
 *         return KafkaSource.strings("orders", "kafka:9092");
 *     }
 *
 *     @Override public void onEntry(ConsumerRecord<String, String> record, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, record.key(), record.value());
 *     }
 * }
 * }</pre>
 *
 * <p>The feed's partitions are the topic's, named by number ({@code "0"}, {@code "1"}, ...), and
 * partitions added to the topic are picked up by the feed's keeper. A cursor is the offset of the
 * next record to read, so operators can seek to an offset, to the end, or to a time, and replay
 * part of a partition. How far a partition is behind is its end offset less the cursor.
 *
 * <p>A node keeps a consumer for each partition it read last, up to {@linkplain #maxIdleConsumers a
 * limit}, so the next read goes on with what the consumer has fetched already. An offset that is no
 * longer in the log, because retention deleted it, is read from wherever the consumer's {@code
 * auto.offset.reset} says: the earliest record unless set otherwise ({@code none} makes such reads
 * fail until an operator seeks).
 *
 * @param <K> the records' keys
 * @param <V> the records' values
 */
@Experimental
public final class KafkaSource<K, V> implements ReverseCursorSource<ConsumerRecord<K, V>, Long>, Bounded<ConsumerRecord<K, V>, Long>,
    TimeSeekable<Long>, Lag<Long> {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSource.class);
    private static final Duration POLL_STEP = Duration.ofMillis(50);
    private static final int BACKWARD_CHUNK = 1_000;

    private final String topic;
    private final Supplier<? extends Consumer<K, V>> consumers;
    private final Duration pollTimeout;
    private final Duration requestTimeout;
    private final int maxIdle;
    /** The consumers no read uses, the last used first. */
    private final Deque<Reader<K, V>> idle = new ArrayDeque<>();
    private int opened;

    private KafkaSource(String topic, Supplier<? extends Consumer<K, V>> consumers, Duration pollTimeout, Duration requestTimeout, int maxIdle) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.consumers = Objects.requireNonNull(consumers, "consumers");
        this.pollTimeout = pollTimeout;
        this.requestTimeout = requestTimeout;
        this.maxIdle = maxIdle;
        if (topic.isBlank() || pollTimeout.isNegative() || !requestTimeout.isPositive() || maxIdle < 0) {
            throw new IllegalArgumentException("topic must not be blank, pollTimeout and maxIdleConsumers not negative, and requestTimeout > 0");
        }
    }

    /** A topic with text keys and values, as UTF-8. */
    public static KafkaSource<String, String> strings(String topic, String bootstrapServers) {
        return of(topic, Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers), StringDeserializer::new, StringDeserializer::new);
    }

    /**
     * A topic read by consumers made from this configuration: at least {@code bootstrap.servers}. Auto
     * commit is turned off; {@code auto.offset.reset} is {@code earliest} and {@code fetch.max.wait.ms} 100
     * unless given, since varde waits between reads itself; a {@code group.id} is not needed. Each consumer
     * gets deserializers of its own, and closes them.
     */
    public static <K, V> KafkaSource<K, V> of(
        String topic, Map<String, ?> config, Supplier<? extends Deserializer<K>> keys, Supplier<? extends Deserializer<V>> values
    ) {
        Map<String, Object> all = new HashMap<>(config);
        all.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        all.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        all.putIfAbsent(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 100);
        return of(topic, () -> new KafkaConsumer<>(all, keys.get(), values.get()));
    }

    /**
     * A topic read by consumers of your own making. They must not commit offsets or subscribe: the source assigns
     * partitions and seeks.
     */
    public static <K, V> KafkaSource<K, V> of(String topic, Supplier<? extends Consumer<K, V>> consumers) {
        return new KafkaSource<>(topic, consumers, Duration.ofSeconds(1), Duration.ofSeconds(30), 8);
    }

    /** This source with another limit on how long a read waits while it can't tell whether there are records: one second unless set. */
    public KafkaSource<K, V> pollTimeout(Duration timeout) {
        return new KafkaSource<>(topic, consumers, timeout, requestTimeout, maxIdle);
    }

    /** This source with another limit on how long a call for partitions, offsets or a position takes before it fails: 30 seconds unless set. */
    public KafkaSource<K, V> requestTimeout(Duration timeout) {
        return new KafkaSource<>(topic, consumers, pollTimeout, timeout, maxIdle);
    }

    /**
     * This source keeping this many consumers for the next reads: 8 unless set. Set it to the partitions a node
     * reads, to keep what is fetched for each of them.
     */
    public KafkaSource<K, V> maxIdleConsumers(int consumers) {
        return new KafkaSource<>(topic, this.consumers, pollTimeout, requestTimeout, consumers);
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
        List<Reader<K, V>> closing;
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
        return use(null, reader -> {
            List<PartitionInfo> infos = reader.consumer.partitionsFor(topic, requestTimeout);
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
        return use(null, reader -> beginning(reader.consumer, partition(partition)));
    }

    /** The offset after the partition's last record, or its last stable offset for a {@code read_committed} consumer. */
    @Override
    public Long latest(String partition) throws Exception {
        return use(null, reader -> end(reader.consumer, partition(partition)));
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
        return use(null, reader -> {
            @Nullable OffsetAndTimestamp found = reader.consumer.offsetsForTimes(Map.of(tp, time.toEpochMilli()), requestTimeout).get(tp);
            return found != null ? found.offset() : end(reader.consumer, tp);
        });
    }

    @Override
    public Long after(String partition, ConsumerRecord<K, V> entry) {
        return entry.offset() + 1;
    }

    /**
     * Reads the partition from the offset: what an earlier read fetched, or else what comes until the partition is
     * known to have nothing more or the poll timeout passes. The next cursor is the offset after the last record
     * given, or the consumer's position when there were none, which moves past transaction markers and aborted
     * records.
     */
    @Override
    public Page<ConsumerRecord<K, V>, Long> read(String partition, Long cursor, int max) throws Exception {
        TopicPartition tp = partition(partition);
        return use(tp, reader -> {
            reader.goOn(tp, cursor);
            if (reader.ahead.isEmpty()) {
                reader.ahead = poll(reader.consumer, tp, Long.MAX_VALUE);
            }
            if (reader.ahead.isEmpty()) {
                reader.next = reader.consumer.position(tp, requestTimeout);
                return reader.next == cursor ? Page.empty(cursor) : Page.last(List.of(), reader.next);
            }
            int size = Math.min(max, reader.ahead.size());
            List<ConsumerRecord<K, V>> records = List.copyOf(reader.ahead.subList(0, size));
            reader.ahead = reader.ahead.subList(size, reader.ahead.size());
            reader.next = records.getLast().offset() + 1;
            // A lag not known yet reads again at once, and finds out.
            return Page.of(records, reader.next, !reader.ahead.isEmpty() || reader.consumer.currentLag(tp).orElse(1) > 0);
        });
    }

    /** Fetches more records than one page has, and gives the rest to the pages before it. */
    @Override
    public Page<ConsumerRecord<K, V>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws Exception {
        TopicPartition tp = partition(partition);
        return use(tp, reader -> {
            Chunk<K, V> chunk = reader.chunk;
            if (chunk == null || chunk.end != cursor || !Objects.equals(chunk.stopAfter, stopAfter)) {
                chunk = chunk(reader, tp, cursor, stopAfter, Math.max(max, BACKWARD_CHUNK));
            }
            int size = Math.min(max, chunk.records.size());
            List<ConsumerRecord<K, V>> page = List.copyOf(chunk.records.subList(0, size));
            List<ConsumerRecord<K, V>> rest = chunk.records.subList(size, chunk.records.size());
            long next = rest.isEmpty() ? chunk.from : page.getLast().offset();
            reader.chunk = rest.isEmpty() ? null : new Chunk<>(next, stopAfter, rest, chunk.from, chunk.floor);
            return Page.of(page, next, next > chunk.floor);
        });
    }

    /** The records in the offsets before {@code cursor}, newest first. */
    private Chunk<K, V> chunk(Reader<K, V> reader, TopicPartition tp, long cursor, @Nullable Long stopAfter, int max) {
        long earliest = beginning(reader.consumer, tp);
        long floor = stopAfter != null ? Math.max(earliest, stopAfter) : earliest;
        long end = Math.min(cursor, end(reader.consumer, tp));
        if (end <= floor) {
            floor = stopAfter != null && cursor <= stopAfter ? stopAfter : floor;
            return new Chunk<>(cursor, stopAfter, List.of(), floor, floor);
        }
        long from = Math.max(floor, end - max);
        reader.seek(tp, from);
        reader.next = Reader.NOWHERE;
        List<ConsumerRecord<K, V>> records = new ArrayList<>();
        while (records.isEmpty() || records.getLast().offset() < end - 1) {
            List<ConsumerRecord<K, V>> polled = poll(reader.consumer, tp, end);
            if (polled.isEmpty()) {
                if (reader.consumer.position(tp, requestTimeout) < end) {
                    throw new IllegalStateException("Kafka gave no more of " + tp + " before offset " + end + " within " + pollTimeout);
                }
                break; // the last offsets have no records, such as transaction markers
            }
            records.addAll(polled);
        }
        return new Chunk<>(cursor, stopAfter, records.stream().filter(record -> record.offset() < end).toList().reversed(), from, floor);
    }

    /**
     * Polls until records come, the consumer knows the partition has nothing after its position (its lag is 0), its
     * position is at {@code end}, or the poll timeout passes; so a read of a partition that is caught up takes one
     * fetch, not the whole timeout.
     */
    private List<ConsumerRecord<K, V>> poll(Consumer<K, V> consumer, TopicPartition tp, long end) {
        long deadline = System.nanoTime() + pollTimeout.toNanos();
        while (true) {
            long left = Math.max(0, deadline - System.nanoTime());
            List<ConsumerRecord<K, V>> records = consumer.poll(Duration.ofNanos(Math.min(left, POLL_STEP.toNanos()))).records(tp);
            if (!records.isEmpty() || consumer.currentLag(tp).orElse(1) == 0 || System.nanoTime() >= deadline
                || (end != Long.MAX_VALUE && consumer.position(tp, requestTimeout) >= end)) {
                return records;
            }
        }
    }

    private long beginning(Consumer<K, V> consumer, TopicPartition tp) {
        return offset(consumer.beginningOffsets(List.of(tp), requestTimeout), tp);
    }

    private long end(Consumer<K, V> consumer, TopicPartition tp) {
        return offset(consumer.endOffsets(List.of(tp), requestTimeout), tp);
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

    /** What is left of a backward read of the offsets from {@code from} up to {@code end}, newest first. */
    private record Chunk<K, V>(long end, @Nullable Long stopAfter, List<ConsumerRecord<K, V>> records, long from, long floor) {}

    /** A consumer, the partition it reads, and what it polled beyond the pages given. */
    private static final class Reader<K, V> {

        static final long NOWHERE = -1;

        private final Consumer<K, V> consumer;
        private @Nullable TopicPartition partition;
        private List<ConsumerRecord<K, V>> ahead = List.of();
        private @Nullable Chunk<K, V> chunk;
        /** The offset a read can go on from as the consumer is. */
        private long next = NOWHERE;

        Reader(Consumer<K, V> consumer) {
            this.consumer = consumer;
        }

        /** Leaves the consumer as it is, with what it has read ahead, if the last read stopped at this offset. */
        void goOn(TopicPartition tp, long offset) {
            if (!tp.equals(partition) || offset != next) {
                seek(tp, offset);
            }
        }

        void seek(TopicPartition tp, long offset) {
            if (!tp.equals(partition)) {
                consumer.assign(List.of(tp));
            }
            consumer.seek(tp, offset);
            partition = tp;
            ahead = List.of();
            chunk = null;
            next = offset;
        }
    }

    @FunctionalInterface
    private interface Use<K, V, T> {
        T apply(Reader<K, V> reader) throws Exception;
    }

    /**
     * Runs this with an idle consumer, the one that reads the partition if there is one, or with a new one. A
     * consumer that fails is closed rather than given back, since a failure can leave it in any state.
     */
    private <T> T use(@Nullable TopicPartition partition, Use<K, V, T> use) throws Exception {
        Reader<K, V> reader = take(partition);
        if (reader == null) {
            reader = new Reader<>(consumers.get());
        }
        T result;
        try {
            result = use.apply(reader);
        } catch (Exception | Error e) {
            closeQuietly(reader);
            throw e;
        }
        Reader<K, V> unneeded = giveBack(reader);
        if (unneeded != null) {
            closeQuietly(unneeded);
        }
        return result;
    }

    /** The partition's consumer; else the one unused the longest, unless the partition can have one of its own; else null. */
    private synchronized @Nullable Reader<K, V> take(@Nullable TopicPartition partition) {
        if (opened == 0) {
            throw new IllegalStateException(this + " isn't open");
        }
        for (Reader<K, V> reader : idle) {
            if (partition != null && partition.equals(reader.partition)) {
                idle.remove(reader);
                return reader;
            }
        }
        return partition == null || idle.size() >= maxIdle ? idle.pollLast() : null;
    }

    /** Makes a consumer idle; returns the one to close for it, if any: the one unused the longest. */
    private synchronized @Nullable Reader<K, V> giveBack(Reader<K, V> reader) {
        if (opened == 0) {
            return reader;
        }
        idle.addFirst(reader);
        return idle.size() > maxIdle ? idle.removeLast() : null;
    }

    private void closeQuietly(Reader<K, V> reader) {
        try {
            reader.consumer.close(CloseOptions.timeout(requestTimeout));
        } catch (RuntimeException e) {
            LOGGER.warn("Closing a consumer of topic {} failed", topic, e);
        }
    }

    @Override
    public String toString() {
        return "KafkaSource[" + topic + "]";
    }
}
