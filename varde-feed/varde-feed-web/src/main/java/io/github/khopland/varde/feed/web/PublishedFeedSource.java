package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Lag;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Full-capability HTTP client for a Varde published feed served with {@link SequenceJsonFormat}.
 *
 * <p>Supports forward polling ({@code ?after=<seq>&limit=<n>}), backward polling
 * ({@code ?before=<seq+1>&limit=<n>}), bounded replay, time-based seeking ({@code ?at=<instant>}),
 * latest seeking, and lag reporting ({@code ?limit=0}) using monotonic sequence cursors.
 *
 * <pre>{@code
 * PublishedFeedSource<OrderEvent> source = PublishedFeedSource.builder(
 *         URI.create("https://orders.example.com/feeds/orders.json"), OrderEvent.class)
 *     .header("Authorization", () -> "Bearer " + tokens.get())
 *     .build();
 * }</pre>
 *
 * @param <E> event payload type
 */
public final class PublishedFeedSource<E> implements
    ReverseCursorSource<PublishedEntry<E>, Long>,
    Bounded<PublishedEntry<E>, Long>,
    TimeSeekable<Long>,
    Lag<Long> {

    private final URI endpoint;
    private final Class<E> payloadType;
    private final JsonMapper mapper;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;
    private final int maxResponseSize;
    private final @Nullable String description;

    private PublishedFeedSource(Builder<E> b) {
        this.endpoint = b.endpoint;
        this.payloadType = b.payloadType;
        this.mapper = b.mapper;
        Http.Headers builtHeaders = b.headers.build();
        this.client = new Http.Client(b.client, b.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = b.timeout;
        this.maxResponseSize = b.maxResponseSize;
        this.description = b.description;
    }

    public static <E> Builder<E> builder(URI endpoint, Class<E> payloadType) {
        return new Builder<>(endpoint, payloadType);
    }

    @Override
    public String description() {
        return description != null ? description : "Published feed " + Describe.safe(endpoint);
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) throws Exception {
        return fetch(withQuery("limit=0")).trimmed();
    }

    @Override
    public Long latest(String partition) throws Exception {
        return fetch(withQuery("limit=0")).last();
    }

    @Override
    public Long at(String partition, Instant time) throws Exception {
        String encoded = URLEncoder.encode(Objects.requireNonNull(time, "time").toString(), StandardCharsets.UTF_8);
        Response<E> response = fetch(withQuery("at=" + encoded + "&limit=0"));
        Long pos = response.atPosition();
        if (pos == null) {
            throw new IOException("Published feed at " + Describe.safe(endpoint) + " did not return 'atPosition' for ?at=" + time);
        }
        return pos;
    }

    @Override
    public long behind(String partition, Long cursor) throws Exception {
        return Math.max(0L, fetch(withQuery("limit=0")).last() - cursor);
    }

    @Override
    public Long after(String partition, PublishedEntry<E> entry) {
        return entry.position();
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }

    @Override
    public Page<PublishedEntry<E>, Long> read(String partition, Long cursor, int max) throws Exception {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        Response<E> response = fetch(withQuery("after=" + cursor + "&limit=" + max));
        if (cursor < response.trimmed()) {
            throw new IllegalStateException("Events " + (cursor + 1) + " to " + response.trimmed() + " of published feed '"
                + response.feed() + "' were deleted by retention before they were read. Seek to beginning to resume.");
        }
        if (response.events().isEmpty()) {
            return Page.empty(cursor);
        }
        return Page.of(response.events(), response.events().getLast().position(), response.more());
    }

    @Override
    public Page<PublishedEntry<E>, Long> readBackward(String partition, Long cursor, int max) throws Exception {
        return readBackward(partition, cursor, null, max);
    }

    @Override
    public Page<PublishedEntry<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) throws Exception {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        if (stopAfter != null && cursor <= stopAfter) {
            return Page.empty(stopAfter);
        }
        long beforeExclusive = cursor == Long.MAX_VALUE ? Long.MAX_VALUE : cursor + 1;
        Response<E> response = fetch(withQuery("before=" + beforeExclusive + "&limit=" + max));
        long floor = stopAfter == null ? response.trimmed() : Math.max(response.trimmed(), stopAfter);
        if (cursor <= floor) {
            return Page.empty(floor);
        }
        if (response.events().isEmpty()) {
            return Page.empty(stopAfter != null ? floor : cursor);
        }
        List<PublishedEntry<E>> events = response.events();
        boolean hitFloor = false;
        if (stopAfter != null) {
            List<PublishedEntry<E>> kept = new ArrayList<>(events.size());
            for (PublishedEntry<E> entry : events) {
                if (entry.position() <= floor) {
                    hitFloor = true;
                    break;
                }
                kept.add(entry);
            }
            events = kept;
            if (events.isEmpty()) {
                return Page.empty(floor);
            }
        }
        long oldest = events.getLast().position();
        long next = Math.max(floor, oldest - 1);
        return Page.of(events, next, !hitFloor && response.more() && next > floor);
    }

    private URI withQuery(String query) {
        String base = endpoint.toString();
        int hash = base.indexOf('#');
        String withoutFragment = hash >= 0 ? base.substring(0, hash) : base;
        char sep = withoutFragment.indexOf('?') >= 0 ? '&' : '?';
        return URI.create(withoutFragment + sep + query);
    }

    private record Response<E>(
        String feed,
        long trimmed,
        long last,
        boolean more,
        @Nullable Long atPosition,
        List<PublishedEntry<E>> events
    ) {}

    private Response<E> fetch(URI uri) throws Exception {
        HttpResponse<InputStream> response = Http.get(
            client.get(), uri, timeout, headers, request -> request.header("Accept", "application/json"));
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            throw Http.failed(response);
        }
        byte[] bytes = Http.body(response, maxResponseSize);
        JsonNode root = mapper.readTree(bytes);
        String feed = root.has("feed") ? root.get("feed").asString("") : "";
        long trimmed = root.has("trimmed") ? root.get("trimmed").asLong(0L) : 0L;
        long last = root.has("last") ? root.get("last").asLong(0L) : 0L;
        boolean more = root.has("more") && root.get("more").asBoolean(false);
        Long atPos = root.has("atPosition") && !root.get("atPosition").isNull() ? root.get("atPosition").asLong() : null;
        List<PublishedEntry<E>> events = new ArrayList<>();
        JsonNode array = root.get("events");
        if (array != null && array.isArray()) {
            for (JsonNode item : array) {
                long position = item.get("position").asLong();
                UUID id = UUID.fromString(item.get("id").asString());
                JsonNode keyNode = item.get("key");
                String key = keyNode != null && !keyNode.isNull() ? keyNode.asString() : null;
                Instant appendedAt = Instant.parse(item.get("appendedAt").asString());
                Instant publishedAt = Instant.parse(item.get("publishedAt").asString());
                E payload = mapper.treeToValue(item.get("payload"), payloadType);
                if (payload == null) {
                    throw new IOException("Event " + position + " of published feed '" + feed + "' decoded to null payload");
                }
                events.add(new PublishedEntry<>(position, id, key, payload, appendedAt, publishedAt));
            }
        }
        return new Response<>(feed, trimmed, last, more, atPos, List.copyOf(events));
    }

    public static final class Builder<E> {

        private final URI endpoint;
        private final Class<E> payloadType;
        private JsonMapper mapper = JsonMapper.shared();
        private @Nullable HttpClient client;
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private Duration timeout = Duration.ofSeconds(15);
        private int maxResponseSize = Http.DEFAULT_MAX_BODY_SIZE;
        private @Nullable String description;

        private Builder(URI endpoint, Class<E> payloadType) {
            this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
            this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
        }

        public Builder<E> mapper(JsonMapper mapper) {
            this.mapper = Objects.requireNonNull(mapper, "mapper");
            return this;
        }

        public Builder<E> client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        public Builder<E> header(String name, String value) {
            headers.put(name, value);
            return this;
        }

        public Builder<E> header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        public Builder<E> headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
            return this;
        }

        public Builder<E> timeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("timeout must be > 0");
            }
            this.timeout = timeout;
            return this;
        }

        public Builder<E> maxResponseSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("maxResponseSize must be >= 1, not " + bytes);
            }
            this.maxResponseSize = bytes;
            return this;
        }

        public Builder<E> description(String description) {
            this.description = Objects.requireNonNull(description, "description");
            return this;
        }

        public PublishedFeedSource<E> build() {
            return new PublishedFeedSource<>(this);
        }
    }
}
