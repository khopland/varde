package io.github.khopland.varde.feed.rabbitmq;

import java.util.Objects;
import java.util.function.Consumer;

import com.rabbitmq.client.Connection;

import tools.jackson.databind.json.JsonMapper;

/**
 * Discoverable one-line factories for {@link RabbitMqSource}.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<Order> {
 *     @Override public FeedSource source() {
 *         return RabbitFeeds.json(connection, "orders.q", Order.class);
 *     }
 *
 *     @Override public void onEntry(Order order, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, order.id(), order);
 *     }
 * }
 * }</pre>
 */
public final class RabbitFeeds {

    private RabbitFeeds() {}

    /** Reads raw {@link RabbitMessage}s from {@code queue}. */
    public static RabbitMqSource<RabbitMessage> messages(Connection connection, String queue) {
        return RabbitMqSource.builder(connection, queue).build();
    }

    /** Reads raw {@link RabbitMessage}s from {@code queue} with custom builder settings. */
    public static RabbitMqSource<RabbitMessage> messages(
        Connection connection,
        String queue,
        Consumer<RabbitMqSource.Builder<RabbitMessage>> configure
    ) {
        RabbitMqSource.Builder<RabbitMessage> b = RabbitMqSource.builder(connection, queue);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Reads UTF-8 text messages from {@code queue}. */
    public static RabbitMqSource<String> text(Connection connection, String queue) {
        return RabbitMqSource.builder(connection, queue).decode(RabbitMessage::bodyAsString).build();
    }

    /** Reads JSON messages from {@code queue} decoded with Jackson into {@code type}. */
    public static <T> RabbitMqSource<T> json(Connection connection, String queue, Class<T> type) {
        return json(connection, queue, type, JsonMapper.shared());
    }

    /** Reads JSON messages from {@code queue} decoded with a custom {@link JsonMapper}. */
    public static <T> RabbitMqSource<T> json(Connection connection, String queue, Class<T> type, JsonMapper mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(mapper, "mapper");
        return RabbitMqSource.builder(connection, queue)
            .decode(msg -> mapper.readValue(msg.body(), type))
            .build();
    }
}
