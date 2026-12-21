package io.github.khopland.varde.feed.nats;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;

import io.nats.client.impl.Headers;

import org.jspecify.annotations.Nullable;

/**
 * A message read from a JetStream stream by a {@link JetStreamSource}.
 *
 * <p>It holds no connection and is never acknowledged: the feed's position is the stream sequence
 * Varde keeps in Postgres.
 */
public final class JetStreamMessage {

    private static final Headers NO_HEADERS = new Headers(null, true);

    private final String stream;
    private final String subject;
    private final long sequence;
    private final Instant time;
    private final Headers headers;
    private final byte[] data;

    /** A message of {@code stream}, stored at {@code sequence} at {@code time}. */
    public JetStreamMessage(String stream, String subject, long sequence, Instant time, @Nullable Headers headers, byte[] data) {
        this.stream = Objects.requireNonNull(stream, "stream");
        this.subject = Objects.requireNonNull(subject, "subject");
        this.sequence = sequence;
        this.time = Objects.requireNonNull(time, "time");
        this.headers = headers == null || headers.isEmpty() ? NO_HEADERS : new Headers(headers, true);
        this.data = Objects.requireNonNull(data, "data").clone();
        if (sequence < 1) {
            throw new IllegalArgumentException("A stream sequence starts at 1, not " + sequence);
        }
    }

    static JetStreamMessage from(io.nats.client.api.MessageInfo info) {
        Headers headers = info.getHeaders();
        byte[] data = info.getData();
        java.time.ZonedDateTime time = info.getTime();
        return new JetStreamMessage(
            Objects.requireNonNull(info.getStream(), "info has no stream"),
            Objects.requireNonNull(info.getSubject(), "info has no subject"),
            info.getSeq(),
            Objects.requireNonNull(time, "info has no time").toInstant(),
            headers,
            data == null ? new byte[0] : data);
    }

    /** The stream the message was read from. */
    public String stream() {
        return stream;
    }

    /** The subject it was published to. */
    public String subject() {
        return subject;
    }

    /** Its sequence in the stream, from 1. The feed's cursor after this message. */
    public long sequence() {
        return sequence;
    }

    /** When the stream stored it. */
    public Instant time() {
        return time;
    }

    /** Its headers, read-only; empty when it has none. */
    public Headers headers() {
        return headers;
    }

    /** The first value of header {@code name}, or null. */
    public @Nullable String header(String name) {
        return headers.getFirst(Objects.requireNonNull(name, "name"));
    }

    /** A copy of its payload. */
    public byte[] data() {
        return data.clone();
    }

    /** Decodes the payload as UTF-8 text. */
    public String dataAsString() {
        return new String(data, StandardCharsets.UTF_8);
    }

    @Override
    public String toString() {
        return "JetStreamMessage[" + stream + " #" + sequence + " " + subject + "]";
    }
}
