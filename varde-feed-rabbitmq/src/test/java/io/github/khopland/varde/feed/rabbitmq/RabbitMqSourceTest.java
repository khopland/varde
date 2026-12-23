package io.github.khopland.varde.feed.rabbitmq;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;

import io.github.khopland.varde.feed.rabbitmq.RabbitMqSource.Receipt;
import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(60)
class RabbitMqSourceTest {

    @Test
    void receivesAcksAndNacksMessages() throws Exception {
        Deque<GetResponse> queue = new ArrayDeque<>();
        queue.add(response(1L, "hello"));
        queue.add(response(2L, "world"));
        List<Long> acked = new ArrayList<>();
        List<Long> nacked = new ArrayList<>();
        AtomicBoolean open = new AtomicBoolean(true);

        Channel fakeChannel = (Channel) Proxy.newProxyInstance(
            Channel.class.getClassLoader(),
            new Class<?>[] { Channel.class },
            (proxy, method, args) -> switch (method.getName()) {
                case "isOpen" -> open.get();
                case "abort" -> { open.set(false); yield null; }
                case "basicGet" -> queue.poll();
                case "basicAck" -> { acked.add((Long) args[0]); yield null; }
                case "basicNack" -> { nacked.add((Long) args[0]); yield null; }
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (AckSource<String, Receipt> source = RabbitMqSource.of(() -> fakeChannel, "orders.q").lanes(2).map(RabbitMqSourceTest::text)) {
            source.open();
            assertThat(source.partitions()).containsExactly("0", "1");
            assertThat(source.description()).isEqualTo("RabbitMQ queue orders.q");

            List<Delivery<String, Receipt>> batch = source.receive("0", 10);
            assertThat(batch).extracting(Delivery::entry).containsExactly("hello", "world");
            assertThat(batch).extracting(delivery -> delivery.receipt().tag()).containsExactly(1L, 2L);

            source.ack("0", List.of(new Receipt(fakeChannel, 1L)));
            source.nack("0", List.of(new Receipt(fakeChannel, 2L)));
            assertThat(acked).containsExactly(1L);
            assertThat(nacked).containsExactly(2L);
            assertThat(source.receive("0", 10)).isEmpty();
        }
        assertThat(open.get()).isFalse();
    }

    @Test
    void returnsUndecodableMessagesAndRequeuesOnNackButNotOnReject() throws Exception {
        Deque<GetResponse> queue = new ArrayDeque<>();
        queue.add(response(1L, "good-1"));
        queue.add(response(2L, "bad"));
        queue.add(response(3L, "good-2"));
        List<String> nacks = new ArrayList<>();

        Channel fakeChannel = (Channel) Proxy.newProxyInstance(
            Channel.class.getClassLoader(),
            new Class<?>[] { Channel.class },
            (proxy, method, args) -> switch (method.getName()) {
                case "isOpen" -> true;
                case "abort" -> null;
                case "basicGet" -> queue.poll();
                case "basicNack" -> { nacks.add(args[0] + ":requeue=" + args[2]); yield null; }
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (AckSource<String, Receipt> source = RabbitMqSource.of(() -> fakeChannel, "orders.q").map(msg -> {
                String body = text(msg);
                if (body.equals("bad")) {
                    throw new IllegalArgumentException("not json");
                }
                return body;
            })) {
            source.open();
            List<Delivery<String, Receipt>> batch = source.receive("0", 10);
            assertThat(batch).extracting(delivery -> delivery.receipt().tag()).containsExactly(1L, 2L, 3L);
            assertThat(batch).extracting(Delivery::decoded).containsExactly(true, false, true);
            assertThat(batch.get(1).failure()).hasMessage("not json");
            assertThat(nacks).isEmpty();

            source.nack("0", List.of(new Receipt(fakeChannel, 2L)));
            source.reject("0", List.of(new Receipt(fakeChannel, 3L)));
            assertThat(nacks).containsExactly("2:requeue=true", "3:requeue=false");
        }
    }

    /** A channel numbering its deliveries from 1, as RabbitMQ's do. */
    private static final class FakeChannel {
        private final Deque<String> queue;
        private final AtomicBoolean open = new AtomicBoolean(true);
        private final List<String> settled = new ArrayList<>();
        private long tag;

        FakeChannel(Deque<String> queue) {
            this.queue = queue;
        }

        Channel channel() {
            return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[] { Channel.class },
                (_, method, args) -> switch (method.getName()) {
                    case "isOpen" -> open.get();
                    case "abort" -> { open.set(false); yield null; }
                    case "basicGet" -> {
                        String body = queue.poll();
                        yield body == null ? null : response(++tag, body);
                    }
                    case "basicAck" -> { settled.add("ack " + args[0]); yield null; }
                    case "basicNack" -> { settled.add("nack " + args[0] + " requeue=" + args[2]); yield null; }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }
    }

    @Test
    void aReceiptIsNeverUsedOnTheChannelThatReplacedItsOwn() throws Exception {
        Deque<String> queue = new ArrayDeque<>(List.of("a", "b"));
        List<FakeChannel> opened = new ArrayList<>();
        try (AckSource<String, Receipt> source = RabbitMqSource.of(() -> {
            FakeChannel channel = new FakeChannel(queue);
            opened.add(channel);
            return channel.channel();
        }, "orders.q").map(RabbitMqSourceTest::text)) {
            source.open();
            Receipt stale = source.receive("0", 1).getFirst().receipt();
            opened.getFirst().open.set(false);

            // The channel is gone but not yet replaced: settling a message doesn't open one.
            assertThatThrownBy(() -> source.ack("0", List.of(stale))).isInstanceOf(IllegalStateException.class).hasMessageContaining("requeued");
            assertThat(opened).hasSize(1);

            Receipt current = source.receive("0", 1).getFirst().receipt();
            assertThat(opened).hasSize(2);
            assertThat(current.channel()).isNotSameAs(stale.channel());

            assertThatThrownBy(() -> source.ack("0", List.of(stale))).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> source.reject("0", List.of(stale))).isInstanceOf(IllegalStateException.class);
            source.nack("0", List.of(stale));
            assertThat(opened.get(1).settled).isEmpty();

            assertThatThrownBy(() -> source.ack("0", List.of(stale, current))).isInstanceOf(IllegalStateException.class).hasMessageStartingWith("1 message");
            assertThat(opened.get(1).settled).containsExactly("ack 1");
            assertThat(opened.get(0).settled).isEmpty();
        }
    }

    @Test
    void aClosedSourceOpensNoChannelUntilOpenedAgain() throws Exception {
        List<FakeChannel> opened = new ArrayList<>();
        RabbitMqSource source = RabbitMqSource.of(() -> {
            FakeChannel channel = new FakeChannel(new ArrayDeque<>(List.of("a")));
            opened.add(channel);
            return channel.channel();
        }, "orders.q");
        source.open();
        source.open();
        Receipt receipt = source.receive("0", 1).getFirst().receipt();
        source.close();
        assertThat(opened.getFirst().open).isTrue();
        source.close();
        assertThat(opened.getFirst().open).isFalse();

        assertThatThrownBy(() -> source.receive("0", 1)).isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
        source.nack("0", List.of(receipt));
        source.close();
        assertThat(opened).hasSize(1);

        source.open();
        assertThat(source.receive("0", 1)).hasSize(1);
        assertThat(opened).hasSize(2);
        source.close();
    }

    @Test
    void aQueueWithManyMessagesIsStreamedAPageAtATime() throws Exception {
        Deque<GetResponse> queue = new ArrayDeque<>();
        for (long tag = 1; tag <= 40; tag++) {
            queue.add(response(tag, "m" + tag));
        }
        List<String> calls = new ArrayList<>();
        AtomicInteger limit = new AtomicInteger();
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        Channel channel = (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[] { Channel.class },
            (_, method, args) -> {
                calls.add(method.getName());
                return switch (method.getName()) {
                    case "isOpen" -> true;
                    case "abort" -> null;
                    case "basicGet" -> {
                        GetResponse next = queue.poll();
                        yield next == null ? null : new GetResponse(next.getEnvelope(), next.getProps(), next.getBody(), queue.size());
                    }
                    case "basicQos" -> { limit.set((int) args[0]); yield null; }
                    case "basicConsume" -> {
                        consumer.set((Consumer) args[2]);
                        // Another consumer takes the last one.
                        for (int left = Math.min(limit.get(), queue.size() - 1); left > 0; left--) {
                            GetResponse next = queue.remove();
                            consumer.get().handleDelivery("c", next.getEnvelope(), next.getProps(), next.getBody());
                        }
                        yield "c";
                    }
                    case "basicCancel" -> { consumer.get().handleCancelOk("c"); yield null; }
                    default -> throw new UnsupportedOperationException(method.getName());
                };
            });
        try (RabbitMqSource source = RabbitMqSource.of(() -> channel, "orders.q")) {
            source.open();
            assertThat(source.receive("0", 25)).extracting(delivery -> delivery.receipt().tag())
                .containsExactlyElementsOf(LongStream.rangeClosed(1, 25).boxed().toList());
            assertThat(limit).hasValue(24);
            assertThat(calls).containsOnlyOnce("basicGet");
            assertThat(source.receive("0", 25)).extracting(delivery -> delivery.receipt().tag())
                .containsExactlyElementsOf(LongStream.rangeClosed(26, 39).boxed().toList());
        }
    }

    /** A queue of 25 messages whose client hands over those that a consumer got only when {@code ready}. */
    private static Channel slowToHandOver(AtomicBoolean open, Callable<?> ready) {
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[] { Channel.class },
            (_, method, args) -> switch (method.getName()) {
                case "isOpen" -> open.get();
                case "abort" -> { open.set(false); yield null; }
                case "basicGet" -> new GetResponse(new Envelope(1, false, "ex", "rk"), new AMQP.BasicProperties(), new byte[0], 24);
                case "basicQos" -> null;
                case "basicConsume" -> { consumer.set((Consumer) args[2]); yield "c"; }
                case "basicCancel" -> {
                    Thread.ofVirtual().start(() -> {
                        try {
                            ready.call();
                            for (long tag = 2; tag <= 25; tag++) {
                                GetResponse next = response(tag, "m" + tag);
                                consumer.get().handleDelivery("c", next.getEnvelope(), next.getProps(), next.getBody());
                            }
                            consumer.get().handleCancelOk("c");
                        } catch (Exception e) {
                            // Never
                        }
                    });
                    yield null;
                }
                default -> throw new UnsupportedOperationException(method.getName());
            });
    }

    @Test
    void messagesThatTheClientIsSlowToHandOverAreReceivedToo() throws Exception {
        AtomicBoolean open = new AtomicBoolean(true);
        Thread receiver = Thread.currentThread();
        Channel channel = slowToHandOver(open, () -> {
            while (receiver.getState() != Thread.State.TIMED_WAITING) {
                Thread.onSpinWait();
            }
            return null;
        });
        try (RabbitMqSource source = new RabbitMqSource(() -> channel, "orders.q", 1, Duration.ofMillis(1), Duration.ofSeconds(30))) {
            source.open();
            assertThat(source.receive("0", 25)).extracting(delivery -> delivery.receipt().tag())
                .containsExactlyElementsOf(LongStream.rangeClosed(1, 25).boxed().toList());
            assertThat(open).isTrue();
        }
    }

    @Test
    void messagesThatTheClientNeverHandsOverGoBackToTheQueue() throws Exception {
        AtomicBoolean open = new AtomicBoolean(true);
        Channel channel = slowToHandOver(open, () -> {
            throw new InterruptedException();
        });
        try (RabbitMqSource source = new RabbitMqSource(() -> channel, "orders.q", 1, Duration.ofMillis(1), Duration.ofMillis(20))) {
            source.open();
            assertThatThrownBy(() -> source.receive("0", 25)).isInstanceOf(IOException.class).hasMessageContaining("orders.q");
            assertThat(open).as("closing the channel requeues them").isFalse();
        }
    }

    @Test
    void aReadEndsWhenTheBrokerCancelsItsConsumer() throws Exception {
        Channel channel = (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[] { Channel.class },
            (_, method, args) -> switch (method.getName()) {
                case "isOpen" -> true;
                case "abort", "basicQos" -> null;
                case "basicGet" -> new GetResponse(new Envelope(1, false, "ex", "rk"), new AMQP.BasicProperties(), new byte[0], 24);
                case "basicConsume" -> {
                    GetResponse second = response(2, "m2");
                    ((Consumer) args[2]).handleDelivery("c", second.getEnvelope(), second.getProps(), second.getBody());
                    ((Consumer) args[2]).handleCancel("c"); // the queue was deleted
                    yield "c";
                }
                default -> throw new UnsupportedOperationException(method.getName());
            });
        try (RabbitMqSource source = new RabbitMqSource(() -> channel, "orders.q", 1, Duration.ofMinutes(5), Duration.ofMinutes(5))) {
            source.open();
            assertThat(source.receive("0", 25)).extracting(delivery -> delivery.receipt().tag()).containsExactly(1L, 2L);
        }
    }

    private static String text(GetResponse message) {
        return new String(message.getBody(), StandardCharsets.UTF_8);
    }

    private static GetResponse response(long tag, String text) {
        return new GetResponse(
            new Envelope(tag, false, "ex", "rk"),
            new AMQP.BasicProperties(),
            text.getBytes(StandardCharsets.UTF_8),
            0
        );
    }
}
