package io.github.khopland.varde.feed.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A RabbitMQ queue read as an {@link AckSource}: messages are taken with manual acknowledgement,
 * acknowledged strictly after Varde commits downstream tasks/DB writes, and nacked with requeue
 * when they are given back (a failed commit, or a halted lane).
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<Order> {
 *     @Override public FeedSource source() {
 *         return RabbitMqSource.of(connection, "orders.q").map(message -> json.readValue(message.getBody(), Order.class));
 *     }
 *
 *     @Override public void onEntry(Order order, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, order.id(), order);
 *     }
 * }
 * }</pre>
 *
 * <p>If the function given to {@link #map} fails for a message, the feed's {@link
 * io.github.khopland.varde.feed.PoisonPolicy} decides: by default the lane halts and the message is
 * requeued until a fixed decoder is deployed or an operator skips it. A rejected message ({@code
 * DEAD_LETTER}, or a skip) is nacked without requeue: give the queue a dead-letter exchange to keep
 * it, or the broker drops it.
 *
 * <p>Each lane has a channel. A delivery belongs to the channel it came on, and the broker requeues it itself when
 * that channel closes.
 */
@Experimental
public final class RabbitMqSource implements AckSource<GetResponse, RabbitMqSource.Receipt> {

    /** Opens the channel of a lane. */
    @FunctionalInterface
    public interface ChannelSupplier {
        Channel openChannel() throws IOException;
    }

    /** What acknowledges a message: its delivery tag, on the channel it came on. */
    public record Receipt(Channel channel, long tag) {
    }

    /** How many messages are worth starting a consumer for, which takes a few round trips rather than one for each message. */
    private static final int CONSUMED = 8;
    /** The longest wait for the next message of a queue that said it has more. */
    private static final Duration GONE_AFTER = Duration.ofMillis(500);
    /** The longest wait for the client to hand over what it had received when the consumer was cancelled. */
    private static final Duration HANDED_OVER_WITHIN = Duration.ofSeconds(10);

    private final ChannelSupplier supplier;
    private final String queue;
    private final List<String> lanes;
    private final Duration goneAfter;
    private final Duration handedOverWithin;
    private final Map<String, Channel> channels = new HashMap<>();
    private int opened;

    RabbitMqSource(ChannelSupplier supplier, String queue, int lanes, Duration goneAfter, Duration handedOverWithin) {
        this.supplier = Objects.requireNonNull(supplier, "channels");
        this.queue = Objects.requireNonNull(queue, "queue");
        this.lanes = AckSource.lanes(lanes);
        this.goneAfter = goneAfter;
        this.handedOverWithin = handedOverWithin;
        if (queue.isBlank()) {
            throw new IllegalArgumentException("queue must not be blank");
        }
    }

    /** A queue read on channels of this connection. */
    public static RabbitMqSource of(Connection connection, String queue) {
        return of(connection::createChannel, queue);
    }

    /** A queue read on these channels, one for each lane. */
    public static RabbitMqSource of(ChannelSupplier channels, String queue) {
        return new RabbitMqSource(channels, queue, 1, GONE_AFTER, HANDED_OVER_WITHIN);
    }

    /** This source with this many receivers at once across the cluster: one unless set. */
    public RabbitMqSource lanes(int lanes) {
        return new RabbitMqSource(supplier, queue, lanes, goneAfter, handedOverWithin);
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
        opened++;
    }

    /** Closes the channels once every engine that opened the source has closed it. */
    @Override
    public synchronized void close() {
        opened = Math.max(0, opened - 1);
        if (opened == 0) {
            channels.values().forEach(RabbitMqSource::abort);
            channels.clear();
        }
    }

    private synchronized Channel channel(String lane) throws IOException {
        if (opened == 0) {
            throw new IllegalStateException("The source of RabbitMQ queue " + queue + " is closed");
        }
        Channel channel = channels.get(lane);
        if (channel == null || !channel.isOpen()) {
            channel = Objects.requireNonNull(supplier.openChannel(), "channel");
            channels.put(lane, channel);
        }
        return channel;
    }

    private static void abort(Channel channel) {
        try {
            channel.abort();
        } catch (IOException | RuntimeException e) {
            // It is closed, one way or the other.
        }
    }

    /**
     * Takes messages one at a time, or streams them to a consumer if the queue has many. If that fails, the channel
     * is closed, which requeues what came on it.
     */
    @Override
    public List<Delivery<GetResponse, Receipt>> receive(String lane, int max) throws Exception {
        Channel channel = channel(lane);
        List<GetResponse> messages = new ArrayList<>();
        try {
            @Nullable GetResponse next;
            while (messages.size() < max && (next = channel.basicGet(queue, false)) != null) {
                messages.add(next);
                int more = Math.min(next.getMessageCount(), max - messages.size());
                if (more >= CONSUMED) {
                    consume(channel, more, messages);
                    break;
                }
            }
        } catch (Exception | Error e) {
            abort(channel);
            throw e;
        }
        return messages.stream().map(message -> Delivery.of(message, new Receipt(channel, message.getEnvelope().getDeliveryTag()))).toList();
    }

    /** Adds this many messages, or fewer if others take them first. */
    private void consume(Channel channel, int count, List<GetResponse> messages) throws Exception {
        BlockingQueue<List<GetResponse>> arrived = new LinkedBlockingQueue<>(); // one at a time, and none at the end
        channel.basicQos(count); // so no more than this many come
        String consumer = channel.basicConsume(queue, false, new DefaultConsumer(channel) {
            @Override
            public void handleDelivery(String tag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) {
                arrived.add(List.of(new GetResponse(envelope, properties, body, 0)));
            }

            @Override
            public void handleCancelOk(String tag) {
                arrived.add(List.of());
            }

            @Override
            public void handleCancel(String tag) { // by the broker, such as when the queue is deleted
                arrived.add(List.of());
            }
        });
        boolean ended = false;
        @Nullable List<GetResponse> next;
        for (int left = count; left > 0 && !ended && (next = poll(arrived, goneAfter)) != null; left--) {
            messages.addAll(next);
            ended = next.isEmpty();
        }
        if (!ended) {
            channel.basicCancel(consumer);
        }
        // What came before that is ours as well. The client may be slow to hand it over, but does so before it says it is done
        while (!ended) {
            next = poll(arrived, handedOverWithin);
            if (next == null) {
                throw new IOException("The client didn't hand over what it had received from RabbitMQ queue " + queue
                    + " within " + handedOverWithin);
            }
            messages.addAll(next);
            ended = next.isEmpty();
        }
    }

    private static <T> @Nullable T poll(BlockingQueue<T> queue, Duration wait) throws InterruptedException {
        return queue.poll(wait.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Acknowledges the messages.
     *
     * @throws IllegalStateException if the channel some came on is closed, after acknowledging the others:
     *     the broker delivers those again
     */
    @Override
    public void ack(String lane, List<Receipt> receipts) throws Exception {
        settle(receipts, "acknowledged", receipt -> receipt.channel().basicAck(receipt.tag(), false));
    }

    /** Requeues the messages. The broker did so itself for those whose channel is closed. */
    @Override
    public void nack(String lane, List<Receipt> receipts) throws Exception {
        settle(receipts.stream().filter(receipt -> receipt.channel().isOpen()).toList(), "requeued",
            receipt -> receipt.channel().basicNack(receipt.tag(), false, true));
    }

    /**
     * Nacks the messages without requeue, so the queue's dead-letter exchange gets them.
     *
     * @throws IllegalStateException if the channel some came on is closed, after rejecting the others: the
     *     broker delivers those again
     */
    @Override
    public void reject(String lane, List<Receipt> receipts) throws Exception {
        settle(receipts, "rejected", receipt -> receipt.channel().basicNack(receipt.tag(), false, false));
    }

    @FunctionalInterface
    private interface Settling {
        void settle(Receipt receipt) throws IOException;
    }

    private void settle(List<Receipt> receipts, String what, Settling settling) throws IOException {
        int gone = 0;
        for (Receipt receipt : receipts) {
            if (receipt.channel().isOpen()) {
                settling.settle(receipt);
            } else {
                gone++;
            }
        }
        if (gone > 0) {
            throw new IllegalStateException(gone + " message(s) of RabbitMQ queue " + queue + " can't be " + what
                + ": the channel they came on is closed, so the broker has requeued them");
        }
    }
}
