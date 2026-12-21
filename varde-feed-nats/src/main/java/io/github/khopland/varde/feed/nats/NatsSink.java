package io.github.khopland.varde.feed.nats;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedSink;

import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.Message;
import io.nats.client.PublishOptions;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;

import org.jspecify.annotations.Nullable;

/**
 * Publishes the events of a published feed to a JetStream subject:
 *
 * <pre>{@code
 * FeedPublication.of(OrderEvents.class, out -> out.to("jetstream", NatsSink.subject(connection, "orders.events")));
 * }</pre>
 *
 * <p>The message id is {@link FeedEvent#id()}, so JetStream drops a publish that is sent again with
 * the same id (raise the stream's duplicate window beyond the longest retry gap). The subject can be
 * derived from the event with {@link #builder(Connection, Function)}; the default is the sink's subject for
 * every event. Headers carry the event id, feed name and position. The body is the event as the
 * engine's payload codec wrote it (JSON with the Spring Boot starter) unless {@link Builder#body}
 * says otherwise.
 *
 * <p>Delivery is at least once: after a failure, events already stored can be published again. The
 * message id makes those repeats harmless inside the stream's duplicate window; consumers should
 * still handle repeats by event id.
 *
 * @param <E> event type
 */
public final class NatsSink<E> implements FeedSink<E> {

    /** Header with the event's id, the same each time the event is sent. */
    public static final String EVENT_ID_HEADER = "Nats-Msg-Id";
    /** Header with the event's feed name. */
    public static final String FEED_HEADER = "Varde-Feed";
    /** Header with the event's position in the published feed. */
    public static final String POSITION_HEADER = "Varde-Position";

    private final Connection connection;
    private final Function<FeedEvent<E>, String> subject;
    private final Function<FeedEvent<E>, byte[]> body;
    private final @Nullable String stream;
    private volatile @Nullable JetStream jetStream;

    private NatsSink(Builder<E> builder) {
        this.connection = builder.connection;
        this.subject = builder.subject;
        this.body = builder.body;
        this.stream = builder.stream;
    }

    /** Publishes every event to {@code subject}. */
    public static <E> NatsSink<E> subject(Connection connection, String subject) {
        return NatsSink.<E>builder(connection, subject).build();
    }

    /** Starts a sink that publishes every event to {@code subject}. */
    public static <E> Builder<E> builder(Connection connection, String subject) {
        Objects.requireNonNull(subject, "subject");
        return new Builder<>(connection, event -> subject);
    }

    /** Starts a sink that derives the subject from each event. */
    public static <E> Builder<E> builder(Connection connection, Function<FeedEvent<E>, String> subject) {
        return new Builder<>(connection, subject);
    }

    /** Publishes each event and waits for JetStream to acknowledge it. */
    @Override
    public void send(List<FeedEvent<E>> events) throws Exception {
        JetStream js = jetStream();
        for (FeedEvent<E> event : events) {
            String resolvedSubject = Objects.requireNonNull(subject.apply(event), "subject");
            Headers headers = new Headers()
                .add(EVENT_ID_HEADER, event.id().toString())
                .add(FEED_HEADER, event.feed())
                .add(POSITION_HEADER, Long.toString(event.position()));
            Message message = NatsMessage.builder()
                .subject(resolvedSubject)
                .headers(headers)
                .data(body.apply(event))
                .build();
            PublishOptions options = stream == null
                ? PublishOptions.builder().messageId(event.id().toString()).build()
                : PublishOptions.builder().expectedStream(stream).messageId(event.id().toString()).build();
            js.publish(message, options);
        }
    }

    private JetStream jetStream() throws Exception {
        JetStream js = jetStream;
        if (js == null) {
            js = connection.jetStream();
            jetStream = js;
        }
        return js;
    }

    /** Configures a {@link NatsSink}. */
    public static final class Builder<E> {

        private final Connection connection;
        private final Function<FeedEvent<E>, String> subject;
        private Function<FeedEvent<E>, byte[]> body = FeedEvent::encoded;
        private @Nullable String stream;

        private Builder(Connection connection, Function<FeedEvent<E>, String> subject) {
            this.connection = Objects.requireNonNull(connection, "connection");
            this.subject = Objects.requireNonNull(subject, "subject");
        }

        /** Writes the message body, for consumers that expect something else than the engine's payload codec writes. */
        public Builder<E> body(Function<FeedEvent<E>, byte[]> body) {
            this.body = Objects.requireNonNull(body, "body");
            return this;
        }

        /** Expects the subject to be bound to this stream (fails the publish otherwise). */
        public Builder<E> stream(String stream) {
            this.stream = Objects.requireNonNull(stream, "stream");
            return this;
        }

        public NatsSink<E> build() {
            return new NatsSink<>(this);
        }
    }
}
