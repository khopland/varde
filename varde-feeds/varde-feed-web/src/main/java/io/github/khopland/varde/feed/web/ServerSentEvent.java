package io.github.khopland.varde.feed.web;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** An event of a Server-Sent Events stream: its id, its type and its data. */
public final class ServerSentEvent {

    private final String id;
    private final String type;
    private final String data;

    private ServerSentEvent(String id, String type, String data) {
        this.id = Objects.requireNonNull(id, "id");
        this.type = Objects.requireNonNull(type, "type");
        this.data = Objects.requireNonNull(data, "data");
    }

    /** An event, as a test of a feed's routing may need one. */
    public static ServerSentEvent of(String id, String type, String data) {
        return new ServerSentEvent(id, type, data);
    }

    /**
     * The last event id the stream had set when this event came: its own {@code id:} field, or
     * an earlier event's if it had none; empty if none had. A read resumes after it.
     */
    public String id() {
        return id;
    }

    /** Its {@code event:} field, or {@code message} if it had none. */
    public String type() {
        return type;
    }

    /** Its {@code data:} lines, joined by line feeds. */
    public String data() {
        return data;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof ServerSentEvent that && id.equals(that.id) && type.equals(that.type) && data.equals(that.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, type, data);
    }

    @Override
    public String toString() {
        return "ServerSentEvent[" + (id.isEmpty() ? "" : id + ", ") + type + "]";
    }
}
