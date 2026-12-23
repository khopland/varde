package io.github.khopland.varde.feed.web;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A Server-Sent Events stream read as a feed, resumed after the last event read with
 * {@code Last-Event-ID}.
 *
 * <p>Each read connects with the cursor as {@code Last-Event-ID} (none for the beginning), takes
 * the events the server sends until it has a page, the stream pauses, or {@linkplain
 * #waitTime the wait time} has passed, and disconnects. The cursor is the last event id
 * the stream set, so the server must give the events after an id again when asked with it, as a
 * server that supports reconnecting does. One that doesn't, and starts every connection at its
 * newest event, loses what it sends between reads: read it with a {@code LiveSource} instead,
 * which stays connected and says it is at most once. Events without an {@code id:} of their own
 * are sent again after a read that ended on them.
 */
@Experimental
public final class SseSource implements CursorSource<ServerSentEvent, String> {

    /** How long a read waits for the next event once it has some, before it returns them. */
    private static final Duration PAUSE = Duration.ofMillis(200);

    private final URI stream;
    private final Http http;
    private final Duration waitTime;

    private SseSource(URI stream, Http http, Duration waitTime) {
        this.stream = stream;
        this.http = http;
        this.waitTime = waitTime;
    }

    public static SseSource of(String stream, HttpOption... http) {
        return new SseSource(URI.create(stream), new Http(http), Duration.ofSeconds(1));
    }

    /**
     * This source with another time that a read stays connected, taking events, once it is answered; it returns sooner
     * with a full page, or when the events pause. One second unless set: much longer holds up one of the node's readers
     * of the feed.
     */
    public SseSource waitTime(Duration waitTime) {
        if (!waitTime.isPositive()) {
            throw new IllegalArgumentException("waitTime must be > 0, not " + waitTime);
        }
        return new SseSource(stream, http, waitTime);
    }

    @Override
    public String description() {
        return "Event stream " + Http.safe(stream);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<String> cursors() {
        return CursorCodec.text();
    }

    /** No last event id: the server decides where a stream starts. */
    @Override
    public String beginning(String partition) {
        return "";
    }

    @Override
    public Page<ServerSentEvent, String> read(String partition, String cursor, int max) throws Exception {
        Connection connection = new Connection(cursor);
        Thread reader = Thread.ofVirtual().name("varde-sse").start(connection);
        try {
            if (connection.poll(http.timeout.toNanos()) == null) {
                throw new HttpTimeoutException("GET " + Http.safe(stream) + " wasn't answered in " + http.timeout);
            }
            List<ServerSentEvent> events = new ArrayList<>();
            String last = cursor;
            long size = 0;
            long end = System.nanoTime() + waitTime.toNanos();
            long wait = waitTime.toNanos();
            while (events.size() < max && size < http.maxSize) {
                Received received;
                try {
                    received = connection.poll(Math.min(wait, end - System.nanoTime()));
                } catch (IOException e) {
                    if (events.isEmpty() && last.equals(cursor)) {
                        throw e;
                    }
                    received = null; // fails again, if it does, once these events are handled
                }
                if (received == null || received.lastId() == null) {
                    return Page.last(events, last);
                }
                last = received.lastId();
                if (received.event() != null) {
                    events.add(received.event());
                    size += received.event().data().length();
                    wait = PAUSE.toNanos();
                }
            }
            // Without a new id, the next read gets the same events again: there is no hurry
            return Page.of(events, last, !last.equals(cursor));
        } finally {
            reader.interrupt();
        }
    }

    /** What the stream gave: its last event id, null when it was answered or ended, and the event if there was data. */
    private record Received(@Nullable String lastId, @Nullable ServerSentEvent event, @Nullable Exception failure) {}

    /** Reads the stream as the HTML standard has a browser do, each event once the one before is taken, until interrupted. */
    private final class Connection implements Runnable {

        private final SynchronousQueue<Received> received = new SynchronousQueue<>();
        private String lastId;
        private String id;
        private String type = "";
        private final StringBuilder data = new StringBuilder();

        Connection(String cursor) {
            this.lastId = cursor;
            this.id = cursor;
        }

        @Nullable Received poll(long nanos) throws Exception {
            Received next = received.poll(nanos, TimeUnit.NANOSECONDS);
            if (next != null && next.failure() != null) {
                throw next.failure();
            }
            return next;
        }

        @Override
        public void run() {
            Received end = new Received(null, null, null);
            try {
                try {
                    connect();
                } catch (IOException | RuntimeException e) {
                    end = new Received(null, null, e);
                }
                received.put(end);
            } catch (InterruptedException e) {
                // The read has what it came for
            }
        }

        private void connect() throws IOException, InterruptedException {
            Map<String, String> sent = new LinkedHashMap<>(Map.of("Accept", "text/event-stream", "Cache-Control", "no-cache"));
            if (!lastId.isEmpty()) {
                sent.put("Last-Event-ID", lastId);
            }
            Http.Answer response = http.get(stream, stream, sent, false);
            try (InputStream in = new BufferedInputStream(response.body())) {
                String type = Objects.requireNonNullElse(response.header("Content-Type"), "text/event-stream");
                if (response.status() != 200 && response.status() != 204) {
                    throw new IOException("GET " + Http.safe(stream) + " answered " + response.status());
                }
                if (response.status() == 200 && !type.toLowerCase(Locale.ROOT).startsWith("text/event-stream")) {
                    throw new IOException("GET " + Http.safe(stream) + " answered with " + type + ", not an event stream");
                }
                received.put(new Received(null, null, null));
                parse(in);
            }
        }

        private void parse(InputStream in) throws IOException, InterruptedException {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            long size = 0;
            int before = 0;
            boolean first = true;
            for (int next = in.read(); next >= 0; next = in.read()) {
                if (next != '\n' && next != '\r') {
                    if (++size > http.maxSize) {
                        throw new IOException("The stream sent an event larger than " + http.maxSize + " bytes");
                    }
                    line.write(next);
                } else if (next == '\r' || before != '\r') {
                    String text = line.toString(StandardCharsets.UTF_8);
                    line.reset();
                    field(first && text.startsWith("\uFEFF") ? text.substring(1) : text);
                    first = false;
                    size = text.isEmpty() ? 0 : size;
                }
                before = next;
            }
        }

        /** A line; an empty one ends an event. */
        private void field(String line) throws InterruptedException {
            if (line.isEmpty()) {
                lastId = id;
                received.put(new Received(lastId, data.isEmpty() ? null : new ServerSentEvent(lastId,
                    type.isEmpty() ? "message" : type, data.substring(0, data.length() - 1)), null));
                data.setLength(0);
                type = "";
                return;
            }
            String[] parts = line.split(":", 2);
            String value = parts.length < 2 ? "" : parts[1].startsWith(" ") ? parts[1].substring(1) : parts[1];
            switch (parts[0]) {
                case "event" -> type = value;
                case "data" -> data.append(value).append('\n');
                case "id" -> id = value.indexOf('\0') < 0 ? value : id;
                default -> {} // comments, retry, and fields the format doesn't have
            }
        }
    }
}
