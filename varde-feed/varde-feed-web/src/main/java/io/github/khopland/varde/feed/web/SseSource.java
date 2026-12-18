package io.github.khopland.varde.feed.web;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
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
import java.util.function.Supplier;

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

    /** How large an event may be unless set: 8 MiB. */
    public static final int DEFAULT_MAX_EVENT_SIZE = Http.DEFAULT_MAX_BODY_SIZE;

    /** How many chunks, of a few KiB each, a read lets the client receive ahead of what it has parsed. */
    private static final int CHUNKS_AHEAD = 8;
    /** How long a read waits for the next event once it has some, before it returns them. */
    private static final Duration PAUSE = Duration.ofMillis(200);

    private final Map<String, URI> streams;
    private final List<String> partitions;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;
    private final Duration waitTime;
    private final int maxEventSize;

    private SseSource(Builder builder) {
        this.streams = Map.copyOf(builder.streams);
        this.partitions = List.copyOf(builder.streams.keySet());
        Http.Headers builtHeaders = builder.headers.build();
        this.client = new Http.Client(builder.client, builder.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = builder.timeout;
        this.waitTime = builder.waitTime;
        this.maxEventSize = builder.maxEventSize;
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
        URI at = stream;
        boolean trusted = true;
        Map<String, String> resolvedHeaders = headers.resolve();
        // The whole of connecting and being answered, redirects included. The request has no timeout of its
        // own, which could end it while the stream is being read.
        long deadline = System.nanoTime() + timeout.toNanos();
        for (int hops = 0; ; hops++) {
            HttpRequest.Builder request = HttpRequest.newBuilder(at)
                .header("Accept", "text/event-stream").header("Cache-Control", "no-cache").GET();
            if (!cursor.isEmpty()) {
                request.header("Last-Event-ID", cursor);
            }
            if (trusted) {
                resolvedHeaders.forEach(request::header);
            }
            Lines lines = new Lines(maxEventSize);
            CompletableFuture<HttpResponse<Void>> response = client.get().sendAsync(request.build(), info -> {
                lines.answered(info);
                return info.statusCode() == 200
                    ? HttpResponse.BodySubscribers.fromSubscriber(lines, _ -> null)
                    : HttpResponse.BodySubscribers.replacing(null);
            });
            // A failure to connect reaches the read through the lines, as a failure of the body does.
            CompletableFuture<?> _ = response.whenComplete((_, failure) -> {
                if (failure != null) {
                    lines.onError(failure);
                }
            });
            try {
                HttpResponse.ResponseInfo info = answer(at, lines, deadline);
                URI target = Http.redirect(at, info.statusCode(), info.headers(), hops);
                if (target == null) {
                    return read(at, info, cursor, max, lines);
                }
                trusted = trusted && Http.sameOrigin(stream, target);
                at = target;
            } finally {
                lines.cancel();
                response.cancel(true);
            }
        }
    }

    private HttpResponse.ResponseInfo answer(URI stream, Lines lines, long deadline) throws Exception {
        Object first = lines.poll(deadline - System.nanoTime());
        if (first == null) {
            throw new HttpTimeoutException("GET " + Describe.safe(stream) + " wasn't answered in " + timeout);
        }
        if (first instanceof Throwable failure) {
            throw failed(failure);
        }
        return (HttpResponse.ResponseInfo) first;
    }

    private Page<ServerSentEvent, String> read(
        URI stream, HttpResponse.ResponseInfo info, String cursor, int max, Lines lines
    ) throws Exception {
        if (info.statusCode() == 204) {
            return Page.empty(cursor);
        }
        if (info.statusCode() != 200) {
            throw new IOException("GET " + Describe.safe(stream) + " answered " + info.statusCode());
        }
        String type = info.headers().firstValue("Content-Type").orElse("text/event-stream");
        if (!type.toLowerCase(Locale.ROOT).startsWith("text/event-stream")) {
            throw new IOException("GET " + Describe.safe(stream) + " answered with " + type + ", not an event stream");
        }
        Parser parser = new Parser(cursor);
        List<ServerSentEvent> events = new ArrayList<>();
        long end = System.nanoTime() + waitTime.toNanos();
        long deadline = end;
        boolean more = false;
        while (true) {
            String line;
            try {
                line = lines.next(deadline);
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (events.isEmpty() && parser.lastId().equals(cursor)) {
                    throw e;
                }
                break;
            }
            if (line == null) {
                break;
            }
            if (parser.line(line)) {
                lines.eventEnded();
                ServerSentEvent event = parser.event();
                if (event != null) {
                    events.add(event);
                    if (events.size() >= max || lines.bytesRead() >= maxEventSize) {
                        more = true;
                        break;
                    }
                    deadline = Math.min(end, System.nanoTime() + PAUSE.toNanos());
                }
            }
        }
        // Without a new id, the next read gets the same events again: there is no hurry.
        return Page.of(events, parser.lastId(), more && !parser.lastId().equals(cursor));
    }

    private static Exception failed(Throwable failure) {
        Throwable cause = failure instanceof CompletionException || failure instanceof ExecutionException ? failure.getCause() : failure;
        return cause instanceof Exception exception ? exception : new IOException(cause);
    }

    @Override
    public String toString() {
        return "SseSource" + streams;
    }

    /**
     * The lines of a response. The client's threads hand over what they receive, a few chunks ahead at
     * most, and the read takes it apart, so neither a line that never ends nor a server that sends
     * faster than it is read fills the memory.
     */
    static final class Lines implements Flow.Subscriber<List<ByteBuffer>> {

        private static final Object END = new Object();

        private final int maxEventSize;
        private final BlockingQueue<Object> queue = new LinkedBlockingQueue<>();
        private volatile Flow.@Nullable Subscription subscription;
        private volatile boolean cancelled;

        // Only the read's thread uses these.
        private final Deque<ByteBuffer> chunk = new ArrayDeque<>();
        private final ByteArrayOutputStream line = new ByteArrayOutputStream();
        private boolean afterCarriageReturn;
        private long eventBytes;
        private long bytesRead;

        Lines(int maxEventSize) {
            this.maxEventSize = maxEventSize;
        }

        void answered(HttpResponse.ResponseInfo info) {
            queue.add(info);
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            if (cancelled) {
                subscription.cancel();
            } else {
                subscription.request(CHUNKS_AHEAD);
            }
        }

        @Override
        public void onNext(List<ByteBuffer> received) {
            queue.add(received);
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
            return nanos <= 0 ? null : queue.poll(nanos, TimeUnit.NANOSECONDS);
        }

        /**
         * The next line, or null if the stream ended or none came before {@code deadline}.
         *
         * @throws IOException if the event it is part of is larger than it may be
         */
        @SuppressWarnings("unchecked")
        @Nullable String next(long deadline) throws Exception {
            while (true) {
                ByteBuffer bytes = chunk.peek();
                if (bytes == null) {
                    Object item = poll(deadline - System.nanoTime());
                    if (item == null || item == END) {
                        return null;
                    }
                    if (item instanceof Throwable failure) {
                        throw failed(failure);
                    }
                    chunk.addAll((List<ByteBuffer>) item);
                    Flow.Subscription current = subscription;
                    if (current != null) {
                        current.request(1);
                    }
                    continue;
                }
                while (bytes.hasRemaining()) {
                    byte next = bytes.get();
                    bytesRead++;
                    boolean secondOfPair = afterCarriageReturn && next == '\n';
                    afterCarriageReturn = next == '\r';
                    if (secondOfPair) {
                        continue;
                    }
                    if (next == '\n' || next == '\r') {
                        String text = line.toString(StandardCharsets.UTF_8);
                        line.reset();
                        return text;
                    }
                    if (++eventBytes > maxEventSize) {
                        throw new IOException("The stream sent an event larger than " + maxEventSize + " bytes");
                    }
                    line.write(next);
                }
                chunk.remove();
            }
        }

        /** The last line ended an event: the next one is counted from here. */
        void eventEnded() {
            eventBytes = 0;
        }

        /** How many bytes {@link #next} went through. */
        long bytesRead() {
            return bytesRead;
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
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);
        private Duration waitTime = Duration.ofSeconds(1);
        private int maxEventSize = DEFAULT_MAX_EVENT_SIZE;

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

        /**
         * The HTTP client to connect with. One of the source's own unless set, which is shut down when the
         * source closes. The source follows redirects itself, so with a {@link #header} the client may
         * not: it would send the header along to other origins.
         */
        public Builder client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        /** A header every request carries, such as {@code Authorization}, except after a redirect to another origin. */
        public Builder header(String name, String value) {
            headers.put(name, value);
            return this;
        }

        /** A header evaluated fresh on each connection (for example, a rotating bearer token). */
        public Builder header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        /** Dynamic headers evaluated fresh on each connection. */
        public Builder headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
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

        /**
         * How large an event may be, in bytes, comments before it included; a larger one fails the read. A
         * page ends early once this much is read. 8 MiB unless set.
         */
        public Builder maxEventSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("An event may be at least a byte, not " + bytes);
            }
            this.maxEventSize = bytes;
            return this;
        }

        /** The source. */
        public SseSource build() {
            return new SseSource(this);
        }
    }
}
