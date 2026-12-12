package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import org.jspecify.annotations.Nullable;

/**
 * A Server-Sent Events stream read as a feed, resumed after the last event read with
 * {@code Last-Event-ID}.
 *
 * <pre>{@code
 * SseSource changes = SseSource.builder(URI.create("https://example.com/changes")).build();
 * Feeds.of(Feed.builder("changes", changes)
 *     .into(CHANGES, event -> Creation.of(event.id(), event.data()).withDedupKey(event.id()))
 *     .pollInterval(Duration.ofSeconds(1))
 *     .build());
 * }</pre>
 *
 * <p>Each read connects with the cursor as {@code Last-Event-ID} (none for the beginning), takes
 * the events the server sends until it has a page, the stream pauses, or {@linkplain
 * Builder#waitTime the wait time} has passed, and disconnects. The cursor is the last event id
 * the stream set, so the server must give the events after an id again when asked with it, as a
 * server that supports reconnecting does. One that doesn't, and starts every connection at its
 * newest event, loses what it sends between reads: read it with a {@code LiveSource} instead,
 * which stays connected and says it is at most once. Events without an {@code id:} of their own
 * are sent again after a read that ended on them.
 *
 * <p>Event ids are opaque here, so the source can't be replayed or seek to a time; an operator
 * can still seek to an id the server knows. Each partition is one stream: one,
 * {@value FeedSource#SINGLE}, for {@link #builder(URI)}, or one per address for {@link #builder(Map)}.
 */
public final class SseSource implements CursorSource<ServerSentEvent, String> {

    /** How many lines a read lets the client receive ahead of what it has parsed. */
    private static final int LINES_AHEAD = 1024;
    /** How long a read waits for the next event once it has some, before it returns them. */
    private static final Duration PAUSE = Duration.ofMillis(200);

    private final Map<String, URI> streams;
    private final List<String> partitions;
    private final Http.Client client;
    private final Map<String, String> headers;
    private final Duration timeout;
    private final Duration waitTime;

    private SseSource(Builder builder) {
        this.streams = Map.copyOf(builder.streams);
        this.partitions = List.copyOf(builder.streams.keySet());
        this.client = new Http.Client(builder.client, builder.timeout);
        this.headers = Map.copyOf(builder.headers);
        this.timeout = builder.timeout;
        this.waitTime = builder.waitTime;
    }

    /** Starts a source for one stream, read as the partition {@value FeedSource#SINGLE}. */
    public static Builder builder(URI stream) {
        return new Builder(Map.of(SINGLE, Objects.requireNonNull(stream, "stream")));
    }

    /** Starts a source for several streams, each the partition it is named by here. */
    public static Builder builder(Map<String, URI> streams) {
        if (streams.isEmpty()) {
            throw new IllegalArgumentException("A source reads at least one stream");
        }
        return new Builder(streams);
    }

    /** The address of a partition's stream. */
    public URI stream(String partition) {
        URI stream = streams.get(partition);
        if (stream == null) {
            throw new IllegalArgumentException("No stream is read as partition '" + partition + "', only " + partitions);
        }
        return stream;
    }

    /** Its streams' URLs, without credentials or queries. */
    @Override
    public String description() {
        return Describe.uris("Event stream", "Event streams", streams.values());
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public void close() {
        client.close();
    }

    /** The last event id, as text; empty for none. */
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
        URI stream = stream(partition);
        HttpRequest.Builder request = HttpRequest.newBuilder(stream).timeout(timeout)
            .header("Accept", "text/event-stream").header("Cache-Control", "no-cache").GET();
        if (!cursor.isEmpty()) {
            request.header("Last-Event-ID", cursor);
        }
        headers.forEach(request::header);
        Lines lines = new Lines();
        HttpClient http = client.get();
        CompletableFuture<HttpResponse<Void>> response = http.sendAsync(request.build(), info -> {
            lines.answered(info);
            return info.statusCode() == 200
                ? HttpResponse.BodySubscribers.fromLineSubscriber(lines, subscriber -> null, StandardCharsets.UTF_8, null)
                : HttpResponse.BodySubscribers.replacing(null);
        });
        // A failure to connect reaches the read through the lines, as a failure of the body does.
        CompletableFuture<?> _ = response.whenComplete((_, failure) -> {
            if (failure != null) {
                lines.onError(failure);
            }
        });
        try {
            return read(stream, cursor, max, lines);
        } finally {
            lines.cancel();
            response.cancel(true);
        }
    }

    private Page<ServerSentEvent, String> read(URI stream, String cursor, int max, Lines lines) throws Exception {
        Object first = lines.poll(timeout.toNanos());
        if (first == null) {
            throw new HttpTimeoutException("GET " + stream + " wasn't answered in " + timeout);
        }
        if (first instanceof Throwable failure) {
            throw failed(failure);
        }
        HttpResponse.ResponseInfo info = (HttpResponse.ResponseInfo) first;
        if (info.statusCode() == 204) {
            return Page.empty(cursor);
        }
        if (info.statusCode() != 200) {
            throw new IOException("GET " + stream + " answered " + info.statusCode());
        }
        String type = info.headers().firstValue("Content-Type").orElse("text/event-stream");
        if (!type.toLowerCase(Locale.ROOT).startsWith("text/event-stream")) {
            throw new IOException("GET " + stream + " answered with " + type + ", not an event stream");
        }
        Parser parser = new Parser(cursor);
        List<ServerSentEvent> events = new ArrayList<>();
        long end = System.nanoTime() + waitTime.toNanos();
        long deadline = end;
        boolean more = false;
        while (true) {
            long wait = deadline - System.nanoTime();
            Object item = wait <= 0 ? null : lines.poll(wait);
            if (item == null || item == Lines.END) {
                break;
            }
            if (item instanceof Throwable failure) {
                if (events.isEmpty() && parser.lastId().equals(cursor)) {
                    throw failed(failure);
                }
                break;
            }
            lines.taken();
            if (parser.line((String) item)) {
                ServerSentEvent event = parser.event();
                if (event != null) {
                    events.add(event);
                    if (events.size() >= max) {
                        more = true;
                        break;
                    }
                    deadline = Math.min(end, System.nanoTime() + PAUSE.toNanos());
                }
            }
        }
        return Page.of(events, parser.lastId(), more);
    }

    private static Exception failed(Throwable failure) {
        Throwable cause = failure instanceof CompletionException || failure instanceof ExecutionException ? failure.getCause() : failure;
        return cause instanceof Exception exception ? exception : new IOException(cause);
    }

    @Override
    public String toString() {
        return "SseSource" + streams;
    }

    /** The lines of a response, handed from the client's threads to the read. */
    private static final class Lines implements Flow.Subscriber<String> {

        static final Object END = new Object();

        private final BlockingQueue<Object> queue = new LinkedBlockingQueue<>();
        private volatile Flow.@Nullable Subscription subscription;
        private volatile boolean cancelled;

        void answered(HttpResponse.ResponseInfo info) {
            queue.add(info);
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            if (cancelled) {
                subscription.cancel();
            } else {
                subscription.request(LINES_AHEAD);
            }
        }

        @Override
        public void onNext(String line) {
            queue.add(line);
        }

        @Override
        public void onError(Throwable failure) {
            queue.add(failure);
        }

        @Override
        public void onComplete() {
            queue.add(END);
        }

        @Nullable Object poll(long nanos) throws InterruptedException {
            return queue.poll(nanos, TimeUnit.NANOSECONDS);
        }

        /** A line was parsed: the client may receive another. */
        void taken() {
            Flow.Subscription current = subscription;
            if (current != null) {
                current.request(1);
            }
        }

        void cancel() {
            cancelled = true;
            Flow.Subscription current = subscription;
            if (current != null) {
                current.cancel();
            }
        }
    }

    /** The event stream format, as the HTML standard has a browser parse it. */
    static final class Parser {

        private String lastId;
        private String idBuffer;
        private String type = "";
        private final StringBuilder data = new StringBuilder();
        private @Nullable ServerSentEvent event;
        private boolean first = true;

        Parser(String lastId) {
            this.lastId = lastId;
            this.idBuffer = lastId;
        }

        /** Parses a line; true if it ended an event, which {@link #event()} then holds, or null if it had no data. */
        boolean line(String line) {
            if (first) {
                first = false;
                if (line.startsWith("﻿")) {
                    line = line.substring(1);
                }
            }
            if (line.isEmpty()) {
                lastId = idBuffer;
                if (data.isEmpty()) {
                    event = null;
                } else {
                    data.setLength(data.length() - 1);
                    event = ServerSentEvent.of(lastId, type.isEmpty() ? "message" : type, data.toString());
                }
                data.setLength(0);
                type = "";
                return true;
            }
            if (line.startsWith(":")) {
                return false;
            }
            int colon = line.indexOf(':');
            String field = colon < 0 ? line : line.substring(0, colon);
            String value = colon < 0 ? "" : line.substring(colon + 1);
            if (value.startsWith(" ")) {
                value = value.substring(1);
            }
            switch (field) {
                case "event" -> type = value;
                case "data" -> data.append(value).append('\n');
                case "id" -> {
                    if (value.indexOf('\0') < 0) {
                        idBuffer = value;
                    }
                }
                default -> {
                    // retry, and fields the format doesn't have, are ignored.
                }
            }
            return false;
        }

        @Nullable ServerSentEvent event() {
            return event;
        }

        /** The last event id as of the last event that ended. */
        String lastId() {
            return lastId;
        }
    }

    /** Sets up an {@link SseSource}. */
    public static final class Builder {

        private final Map<String, URI> streams;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);
        private Duration waitTime = Duration.ofSeconds(1);

        private Builder(Map<String, URI> streams) {
            Map<String, URI> copy = new LinkedHashMap<>();
            streams.forEach((partition, stream) -> {
                if (Objects.requireNonNull(partition, "partition").isBlank()) {
                    throw new IllegalArgumentException("A partition's name can't be blank");
                }
                copy.put(partition, Objects.requireNonNull(stream, "stream"));
            });
            this.streams = copy;
        }

        /** The HTTP client to connect with. One of the source's own, following redirects, unless set; it is shut down when the source closes. */
        public Builder client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        /** A header every request carries, such as {@code Authorization}. */
        public Builder header(String name, String value) {
            headers.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
            Http.checkHeaders(headers);
            return this;
        }

        /** How long connecting and being answered may take. 30 seconds unless set. */
        public Builder timeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("A timeout must be positive, not " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        /**
         * How long a read stays connected, taking events, once it is answered; it returns sooner
         * with a full page, or when the events pause. One second unless set: much longer holds up
         * one of the node's readers of the feed.
         */
        public Builder waitTime(Duration waitTime) {
            if (!Objects.requireNonNull(waitTime, "waitTime").isPositive()) {
                throw new IllegalArgumentException("A wait time must be positive, not " + waitTime);
            }
            this.waitTime = waitTime;
            return this;
        }

        /** The source. */
        public SseSource build() {
            return new SseSource(this);
        }
    }
}
