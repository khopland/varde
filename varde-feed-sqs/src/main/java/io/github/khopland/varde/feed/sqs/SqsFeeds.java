package io.github.khopland.varde.feed.sqs;

import java.util.Objects;
import java.util.function.Consumer;

import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import tools.jackson.databind.json.JsonMapper;

/**
 * Discoverable one-line factories for {@link SqsSource}.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<Order> {
 *     @Override public FeedSource source() {
 *         return SqsFeeds.json(sqs, queueUrl, Order.class);
 *     }
 *
 *     @Override public void onEntry(Order order, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, order.id(), order);
 *     }
 * }
 * }</pre>
 */
public final class SqsFeeds {

    private SqsFeeds() {}

    /** Reads raw SQS {@link Message}s from {@code queueUrl}. */
    public static SqsSource<Message> messages(SqsClient sqs, String queueUrl) {
        return SqsSource.builder(sqs, queueUrl).build();
    }

    /** Reads raw SQS {@link Message}s with custom builder settings (lanes, waitTime, visibilityTimeout). */
    public static SqsSource<Message> messages(SqsClient sqs, String queueUrl, Consumer<SqsSource.Builder<Message>> configure) {
        SqsSource.Builder<Message> b = SqsSource.builder(sqs, queueUrl);
        Objects.requireNonNull(configure, "configure").accept(b);
        return b.build();
    }

    /** Reads message bodies as text from {@code queueUrl}. */
    public static SqsSource<String> text(SqsClient sqs, String queueUrl) {
        return SqsSource.builder(sqs, queueUrl).decode(Message::body).build();
    }

    /** Reads JSON message bodies from {@code queueUrl} decoded with Jackson into {@code type}. */
    public static <T> SqsSource<T> json(SqsClient sqs, String queueUrl, Class<T> type) {
        return json(sqs, queueUrl, type, JsonMapper.shared());
    }

    /** Reads JSON message bodies from {@code queueUrl} decoded with a custom {@link JsonMapper}. */
    public static <T> SqsSource<T> json(SqsClient sqs, String queueUrl, Class<T> type, JsonMapper mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(mapper, "mapper");
        return SqsSource.builder(sqs, queueUrl)
            .decode(msg -> mapper.readValue(msg.body(), type))
            .build();
    }
}
