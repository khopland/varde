package io.github.khopland.varde.feed.rabbitmq;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;

import io.github.khopland.varde.feed.source.Delivery;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
                case "close" -> { open.set(false); yield null; }
                case "basicGet" -> queue.poll();
                case "basicAck" -> { acked.add((Long) args[0]); yield null; }
                case "basicNack" -> { nacked.add((Long) args[0]); yield null; }
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (RabbitMqSource<String> source = RabbitMqSource.builder(() -> fakeChannel, "orders.q")
            .decode(RabbitMessage::bodyAsString)
            .lanes(2)
            .build()) {
            source.open();
            assertThat(source.partitions()).containsExactly("0", "1");
            assertThat(source.description()).isEqualTo("RabbitMQ queue orders.q");

            List<Delivery<String, Long>> batch = source.receive("0", 10);
            assertThat(batch).extracting(Delivery::entry).containsExactly("hello", "world");
            assertThat(batch).extracting(Delivery::receipt).containsExactly(1L, 2L);

            source.ack("0", List.of(1L));
            source.nack("0", List.of(2L));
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
                case "close" -> null;
                case "basicGet" -> queue.poll();
                case "basicNack" -> { nacks.add(args[0] + ":requeue=" + args[2]); yield null; }
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (RabbitMqSource<String> source = RabbitMqSource.builder(() -> fakeChannel, "orders.q")
            .decode(msg -> {
                String body = msg.bodyAsString();
                if (body.equals("bad")) {
                    throw new IllegalArgumentException("not json");
                }
                return body;
            })
            .build()) {
            source.open();
            List<Delivery<String, Long>> batch = source.receive("0", 10);
            assertThat(batch).extracting(Delivery::receipt).containsExactly(1L, 2L, 3L);
            assertThat(batch).extracting(Delivery::decoded).containsExactly(true, false, true);
            assertThat(batch.get(1).failure()).hasMessage("not json");
            assertThat(nacks).isEmpty();

            source.nack("0", List.of(2L));
            source.reject("0", List.of(3L));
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
                    case "close" -> { open.set(false); yield null; }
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
        try (RabbitMqSource<String> source = RabbitMqSource.builder(() -> {
            FakeChannel channel = new FakeChannel(queue);
            opened.add(channel);
            return channel.channel();
        }, "orders.q").decode(RabbitMessage::bodyAsString).build()) {
            source.open();
            long stale = source.receive("0", 1).getFirst().receipt();
            opened.getFirst().open.set(false);

            // The channel is gone but not yet replaced: settling a message doesn't open one.
            assertThatThrownBy(() -> source.ack("0", List.of(stale))).isInstanceOf(IllegalStateException.class).hasMessageContaining("requeued");
            assertThat(opened).hasSize(1);

            long current = source.receive("0", 1).getFirst().receipt();
            assertThat(opened).hasSize(2);
            assertThat(current).isNotEqualTo(stale);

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
        RabbitMqSource<RabbitMessage> source = RabbitMqSource.builder(() -> {
            FakeChannel channel = new FakeChannel(new ArrayDeque<>(List.of("a")));
            opened.add(channel);
            return channel.channel();
        }, "orders.q").build();
        source.open();
        source.open();
        long receipt = source.receive("0", 1).getFirst().receipt();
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

    private static GetResponse response(long tag, String text) {
        return new GetResponse(
            new Envelope(tag, false, "ex", "rk"),
            new AMQP.BasicProperties(),
            text.getBytes(StandardCharsets.UTF_8),
            0
        );
    }
}
