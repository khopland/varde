package io.github.khopland.varde.feed.nats;

import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.feed.source.CursorSource;

import io.nats.client.Connection;

/**
 * Discoverable one-line factories for {@link JetStreamSource}.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<JetStreamMessage> {
 *     @Override public FeedSource source() {
 *         return NatsFeeds.messages(connection, "ORDERS");
 *     }
 *
 *     @Override public void onEntry(JetStreamMessage message, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, message.subject(), message.dataAsString());
 *     }
 * }
 * }</pre>
 */
public final class NatsFeeds {

    private NatsFeeds() {}

    /** Reads raw {@link JetStreamMessage}s from {@code stream}. */
    public static JetStreamSource messages(Connection connection, String stream) {
        return JetStreamSource.builder(connection, stream).build();
    }

    /** Reads raw {@link JetStreamMessage}s from {@code stream} with custom builder settings. */
    public static JetStreamSource messages(Connection connection, String stream, Consumer<JetStreamSource.Builder> configure) {
        JetStreamSource.Builder b = JetStreamSource.builder(connection, stream);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /**
     * Reads UTF-8 text messages from {@code stream}. The source keeps every capability but
     * {@link io.github.khopland.varde.feed.source.Bounded}: a decoded string no longer holds its
     * sequence. Use {@link JetStreamSource} directly, or {@code map(value -> ..., value -> sequence + 1)}
     * when a decoded value knows its sequence.
     */
    public static CursorSource<String, Long> text(Connection connection, String stream) {
        return messages(connection, stream).map(JetStreamMessage::dataAsString);
    }
}
