package io.github.khopland.varde.feed.rabbitmq;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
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
 * acknowledged strictly after Varde commits downstream tasks/DB writes, and nacked with requeue
 * when they are given back (a failed commit, or a halted lane).
 *
 * <p>A message that can't be decoded comes back as {@link Delivery#undecodable}, and the feed's
 * {@link io.github.khopland.varde.feed.PoisonPolicy} decides: by default the lane halts and the
 * message is requeued until a fixed decoder is deployed or an operator skips it. A rejected
 * message ({@code DEAD_LETTER}, or a skip) is nacked without requeue: give the queue a
 * dead-letter exchange to keep it, or the broker drops it.
 *
 * <p>A delivery belongs to the channel it came on, and the broker requeues it itself when that channel
 * closes. A receipt remembers its channel, so one from a channel that is gone is never used on the one
 * that replaced it, where its tag is another message's.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<String> {
 *     @Override public FeedSource source() {
 *         return RabbitFeeds.text(connection, "orders.q");
 *     }
 *
 *     @Override public void onEntry(String message, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, orderId(message), message);
 *     }
 * }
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

    /** A receipt is a delivery tag, which a channel counts from 1, below the number of its channel. */
    private static final int TAG_BITS = 48;
    private static final long TAG = (1L << TAG_BITS) - 1;
    private static final long GENERATIONS = 0x7FFF;

    private final String queue;
    private final ChannelSupplier channelSupplier;
    private final Decoder<E> decoder;
    private final List<String> lanes;
    private final AtomicLong channels = new AtomicLong();
    private final Map<String, ChannelSlot> slots = new ConcurrentHashMap<>();
    private int opens;
    private volatile boolean closed;

    private RabbitMqSource(Builder<E> builder) {
        this.queue = builder.queue;
        this.channelSupplier = builder.channelSupplier;
        this.decoder = builder.decoder;
        this.lanes = IntStream.range(0, builder.lanes).mapToObj(String::valueOf).toList();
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
    public synchronized void open() {
        opens++;
        closed = false;
    }

    @Override
    public synchronized void close() {
        opens = Math.max(0, opens - 1);
        if (opens == 0) {
            closed = true;
            slots.values().removeIf(slot -> {
                slot.closeQuietly();
                return true;
            });
        }
    }

    @Override
    public List<Delivery<E, Long>> receive(String lane, int max) throws Exception {
        Objects.requireNonNull(lane, "lane");
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        ChannelSlot slot = slots.computeIfAbsent(lane, _ -> new ChannelSlot());
        synchronized (slot) {
            // Under the slot's lock, which closing it takes too, so no channel is opened after that.
            if (closed) {
                throw new IllegalStateException("The source of RabbitMQ queue " + queue + " is closed");
            }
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
                    tagsSoFar.add(tag);
                    E entry;
                    try {
                        entry = Objects.requireNonNull(decoder.decode(RabbitMessage.from(resp)), "decoded entry");
                    } catch (Exception e) {
                        out.add(Delivery.undecodable(slot.receipt(tag), e));
                        continue;
                    }
                    out.add(Delivery.of(entry, slot.receipt(tag)));
                }
                return out;
            } catch (Throwable t) {
                for (long tag : tagsSoFar) {
                    try {
                        channel.basicNack(tag, false, true);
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

    /**
     * Acknowledges the messages.
     *
     * @throws IllegalStateException if the channel some came on is gone, after acknowledging the others:
     *     the broker delivers those again
     */
    @Override
    public void ack(String lane, List<Long> receipts) throws Exception {
        int gone = settle(lane, receipts, (channel, tag) -> channel.basicAck(tag, false));
        if (gone > 0) {
            throw new IllegalStateException(gone(gone, lane, "acknowledged"));
        }
    }

    /** Requeues the messages. The broker did so itself for those whose channel is gone. */
    @Override
    public void nack(String lane, List<Long> receipts) throws Exception {
        int gone = settle(lane, receipts, (channel, tag) -> channel.basicNack(tag, false, true));
        if (gone > 0) {
            log.debug("{}", gone(gone, lane, "requeued"));
        }
    }

    /**
     * Nacks the messages without requeue, so the queue's dead-letter exchange gets them.
     *
     * @throws IllegalStateException if the channel some came on is gone, after rejecting the others: the
     *     broker delivers those again
     */
    @Override
    public void reject(String lane, List<Long> receipts) throws Exception {
        int gone = settle(lane, receipts, (channel, tag) -> channel.basicNack(tag, false, false));
        if (gone > 0) {
            throw new IllegalStateException(gone(gone, lane, "rejected"));
        }
    }

    private String gone(int count, String lane, String what) {
        return count + " message(s) of RabbitMQ queue " + queue + " can't be " + what
            + ": the channel lane '" + lane + "' received them on is closed, so the broker has requeued them";
    }

    @FunctionalInterface
    private interface Settling {
        void settle(Channel channel, long tag) throws IOException;
    }

    /** Settles the messages whose channel is still open; returns how many others there were. */
    private int settle(String lane, List<Long> receipts, Settling settling) throws IOException {
        Objects.requireNonNull(lane, "lane");
        Objects.requireNonNull(receipts, "receipts");
        ChannelSlot slot = slots.get(lane);
        if (slot == null) {
            return receipts.size();
        }
        int gone = 0;
        synchronized (slot) {
            for (long receipt : receipts) {
                Channel channel = slot.channelOf(receipt);
                if (channel == null) {
                    gone++;
                } else {
                    settling.settle(channel, receipt & TAG);
                }
            }
        }
        return gone;
    }

    /** A lane's channel, and which of the source's channels it is. */
    private final class ChannelSlot {
        private @Nullable Channel channel;
        private long generation;

        Channel channel() throws IOException {
            Channel current = channel;
            if (current == null || !current.isOpen()) {
                current = Objects.requireNonNull(channelSupplier.openChannel(), "channel");
                channel = current;
                generation = channels.getAndIncrement() & GENERATIONS;
            }
            return current;
        }

        long receipt(long tag) {
            return generation << TAG_BITS | tag;
        }

        /** The channel a receipt came on, if it is still open. */
        @Nullable Channel channelOf(long receipt) {
            return channel != null && channel.isOpen() && receipt >>> TAG_BITS == generation ? channel : null;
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

        public RabbitMqSource<E> build() {
            return new RabbitMqSource<>(this);
        }
    }
}
