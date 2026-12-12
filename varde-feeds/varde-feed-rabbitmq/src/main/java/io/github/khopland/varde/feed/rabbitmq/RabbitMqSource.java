package io.github.khopland.varde.feed.rabbitmq;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A RabbitMQ queue read as an {@link AckSource}: messages are pulled with manual acknowledgement,
 * acknowledged strictly after Varde commits downstream tasks/DB writes, and nacked (requeued by
 * default) on commit failure.
 *
 * <p>A message that can't be decoded, or whose filter or route throws, is rejected without
 * requeue whatever {@link Builder#requeueOnNack} says, since it would fail again on every
 * redelivery and block its lane: give the queue a dead-letter exchange to keep such messages,
 * or the broker drops them.
 *
 * <pre>{@code
 * Feed<String> orders = Feed.of("orders", RabbitFeeds.text(connection, "orders.q"))
 *     .to(ORDERS, msg -> ...);
 * }</pre>
 *
 * @param <E> decoded entry type
 */
public final class RabbitMqSource<E> implements AckSource<E, Long> {

    @FunctionalInterface
    public interface Decoder<E> {
        E decode(RabbitMessage message) throws Exception;
    }

    @FunctionalInterface
    public interface ChannelSupplier {
        Channel openChannel() throws IOException;
    }

    private static final Logger log = LoggerFactory.getLogger(RabbitMqSource.class);

    private final String queue;
    private final ChannelSupplier channelSupplier;
    private final Decoder<E> decoder;
    private final List<String> lanes;
    private final boolean requeueOnNack;
    private final AtomicInteger opens = new AtomicInteger();
    private final Map<String, ChannelSlot> slots = new ConcurrentHashMap<>();

    private RabbitMqSource(Builder<E> builder) {
        this.queue = builder.queue;
        this.channelSupplier = builder.channelSupplier;
        this.decoder = builder.decoder;
        this.lanes = IntStream.range(0, builder.lanes).mapToObj(String::valueOf).toList();
        this.requeueOnNack = builder.requeueOnNack;
    }

    public static Builder<RabbitMessage> builder(Connection connection, String queue) {
        Objects.requireNonNull(connection, "connection");
        return builder(connection::createChannel, queue);
    }

    public static Builder<RabbitMessage> builder(ChannelSupplier channelSupplier, String queue) {
        return new Builder<>(Objects.requireNonNull(channelSupplier, "channelSupplier"), queue, msg -> msg);
    }

    public String queue() {
        return queue;
    }

    @Override
    public String description() {
        return "RabbitMQ queue " + queue;
    }

    @Override
    public List<String> partitions() {
        return lanes;
    }

    @Override
    public void open() {
        opens.incrementAndGet();
    }

    @Override
    public void close() {
        if (opens.decrementAndGet() <= 0) {
            opens.set(0);
            for (ChannelSlot slot : slots.values()) {
                slot.closeQuietly();
            }
            slots.clear();
        }
    }

    @Override
    public List<Delivery<E, Long>> receive(String lane, int max) throws Exception {
        Objects.requireNonNull(lane, "lane");
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        ChannelSlot slot = slots.computeIfAbsent(lane, _ -> new ChannelSlot(channelSupplier));
        synchronized (slot) {
            Channel channel = slot.channel();
            List<Delivery<E, Long>> out = new ArrayList<>();
            List<Long> tagsSoFar = new ArrayList<>();
            try {
                for (int i = 0; i < max; i++) {
                    GetResponse resp = channel.basicGet(queue, false);
                    if (resp == null) {
                        break;
                    }
                    long tag = resp.getEnvelope().getDeliveryTag();
                    E entry;
                    try {
                        entry = Objects.requireNonNull(decoder.decode(RabbitMessage.from(resp)), "decoded entry");
                    } catch (Exception e) {
                        log.error("Can't decode message {} of RabbitMQ queue {}; rejecting it without requeue", tag, queue, e);
                        channel.basicNack(tag, false, false);
                        continue;
                    }
                    tagsSoFar.add(tag);
                    out.add(Delivery.of(entry, tag));
                }
                return out;
            } catch (Throwable t) {
                for (long tag : tagsSoFar) {
                    try {
                        channel.basicNack(tag, false, requeueOnNack);
                    } catch (Throwable suppressed) {
                        t.addSuppressed(suppressed);
                    }
                }
                if (t instanceof IOException) {
                    slot.closeQuietly();
                }
                throw t;
            }
        }
    }

    @Override
    public void ack(String lane, List<Long> receipts) throws Exception {
        Objects.requireNonNull(lane, "lane");
        Objects.requireNonNull(receipts, "receipts");
        if (receipts.isEmpty()) {
            return;
        }
        ChannelSlot slot = slots.get(lane);
        if (slot == null) {
            throw new IllegalStateException("No open RabbitMQ channel for lane '" + lane + "'");
        }
        synchronized (slot) {
            Channel channel = slot.channel();
            for (long tag : receipts) {
                channel.basicAck(tag, false);
            }
        }
    }

    @Override
    public void nack(String lane, List<Long> receipts) throws Exception {
        Objects.requireNonNull(lane, "lane");
        Objects.requireNonNull(receipts, "receipts");
        if (receipts.isEmpty()) {
            return;
        }
        ChannelSlot slot = slots.get(lane);
        if (slot == null) {
            return;
        }
        synchronized (slot) {
            Channel channel = slot.channel();
            for (long tag : receipts) {
                channel.basicNack(tag, false, requeueOnNack);
            }
        }
    }

    /** Nacks the messages without requeue, so the queue's dead-letter exchange gets them. */
    @Override
    public void reject(String lane, List<Long> receipts) throws Exception {
        Objects.requireNonNull(lane, "lane");
        Objects.requireNonNull(receipts, "receipts");
        if (receipts.isEmpty()) {
            return;
        }
        ChannelSlot slot = slots.get(lane);
        if (slot == null) {
            return;
        }
        synchronized (slot) {
            Channel channel = slot.channel();
            for (long tag : receipts) {
                channel.basicNack(tag, false, false);
            }
        }
    }

    private static final class ChannelSlot {
        private final ChannelSupplier supplier;
        private @Nullable Channel channel;

        ChannelSlot(ChannelSupplier supplier) {
            this.supplier = supplier;
        }

        Channel channel() throws IOException {
            if (channel == null || !channel.isOpen()) {
                channel = Objects.requireNonNull(supplier.openChannel(), "channel");
            }
            return channel;
        }

        synchronized void closeQuietly() {
            Channel ch = channel;
            channel = null;
            if (ch != null && ch.isOpen()) {
                try {
                    ch.close();
                } catch (Exception e) {
                    log.debug("Failed to close RabbitMQ channel", e);
                }
            }
        }
    }

    public static final class Builder<E> {
        private final ChannelSupplier channelSupplier;
        private final String queue;
        private final Decoder<E> decoder;
        private int lanes = 1;
        private boolean requeueOnNack = true;

        private Builder(ChannelSupplier channelSupplier, String queue, Decoder<E> decoder) {
            this.channelSupplier = channelSupplier;
            this.queue = Objects.requireNonNull(queue, "queue");
            if (queue.isBlank()) {
                throw new IllegalArgumentException("queue must not be blank");
            }
            this.decoder = decoder;
        }

        public <T> Builder<T> decode(Decoder<T> decoder) {
            Builder<T> next = new Builder<>(channelSupplier, queue, Objects.requireNonNull(decoder, "decoder"));
            next.lanes = this.lanes;
            next.requeueOnNack = this.requeueOnNack;
            return next;
        }

        /** Number of concurrent receiver lanes across the cluster (default {@code 1}). */
        public Builder<E> lanes(int lanes) {
            if (lanes < 1) {
                throw new IllegalArgumentException("lanes must be >= 1, not " + lanes);
            }
            this.lanes = lanes;
            return this;
        }

        /** Whether {@code basicNack} requeues messages (default {@code true}). */
        public Builder<E> requeueOnNack(boolean requeueOnNack) {
            this.requeueOnNack = requeueOnNack;
            return this;
        }

        public RabbitMqSource<E> build() {
            return new RabbitMqSource<>(this);
        }
    }
}
