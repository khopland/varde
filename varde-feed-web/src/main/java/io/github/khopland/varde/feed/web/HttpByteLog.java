package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.khopland.varde.feed.source.FeedSource;

import org.jspecify.annotations.Nullable;

/**
 * Logs read over HTTP by range ({@code Range: bytes=<offset>-<end>}), as any static file server,
 * CDN or object store serves a file: one address per partition.
 *
 * <pre>{@code
 * LogSource<String> events = LogSource.builder(HttpByteLog.builder(URI.create("https://example.com/events.json-seq")).build(),
 *     Framing.jsonSeq(), EntryDecoder.text()).build();
 * }</pre>
 *
 * <p>A server that ignores the range and sends the whole file is read too, but each read then
 * downloads it all.
 */
public final class HttpByteLog implements ByteLog {

    private static final Pattern CONTENT_RANGE = Pattern.compile("bytes\\s+(?:(\\d+)-\\d+|\\*)/(\\d+|\\*)");

    private static final int SKIP_BUFFER = 64 * 1024;

    private final Map<String, URI> logs;
    private final List<String> partitions;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;

    private HttpByteLog(Builder builder) {
        this.logs = Map.copyOf(builder.logs);
        this.partitions = List.copyOf(builder.logs.keySet());
        Http.Headers builtHeaders = builder.headers.build();
        this.client = new Http.Client(builder.client, builder.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = builder.timeout;
    }

    /** Starts a log at one address, the partition {@value FeedSource#SINGLE}. */
    public static Builder builder(URI log) {
        return new Builder(Map.of(FeedSource.SINGLE, Objects.requireNonNull(log, "log")));
    }

    /** Starts logs at several addresses, each the partition it is named by here. */
    public static Builder builder(Map<String, URI> logs) {
        if (logs.isEmpty()) {
            throw new IllegalArgumentException("A log has at least one address");
        }
        return new Builder(logs);
    }

    /** Its logs' URLs, without credentials or queries. */
    @Override
    public String description() {
        return Describe.uris("Log", "Logs", logs.values());
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public byte[] read(String partition, long offset, int max) throws Exception {
        URI log = log(partition);
        LogSource.checkOffset(offset);
        long last = offset > Long.MAX_VALUE - max ? Long.MAX_VALUE : offset + max - 1;
        HttpResponse<InputStream> response = get(log, "bytes=" + offset + "-" + last);
        // Closed however the read ends: a body left open, as when a Content-Range can't be read, holds its connection.
        try (InputStream in = response.body()) {
            return switch (response.statusCode()) {
                case 206 -> {
                    long start = contentRange(response.headers()).start();
                    if (start != offset) {
                        throw new IOException("GET " + Describe.safe(log) + " sent bytes from " + start + " when asked for " + offset);
                    }
                    yield Http.body(response, max);
                }
                case 416 -> {
                    long length = contentRange(response.headers()).length();
                    if (length >= 0 && offset > length) {
                        throw pastTheEnd(partition, log, offset, length);
                    }
                    yield new byte[0];
                }
                case 200 -> {
                    long length = response.headers().firstValueAsLong("Content-Length").orElse(-1);
                    if (length >= 0 && offset >= length) {
                        if (offset > length) {
                            throw pastTheEnd(partition, log, offset, length);
                        }
                        yield new byte[0];
                    }
                    long skipped = skip(in, offset);
                    if (skipped < offset) {
                        throw pastTheEnd(partition, log, offset, skipped);
                    }
                    yield in.readNBytes(max);
                }
                default -> throw Http.failed(response);
            };
        }
    }

    private static IllegalStateException pastTheEnd(String partition, URI log, long offset, long length) {
        return new IllegalStateException("The cursor, " + offset + ", is past the end of " + Describe.safe(log) + ", " + length
            + " bytes: was it cut or replaced? Seek partition " + partition + " to read it again");
    }

    /** Reads past {@code count} bytes; returns how many there were, fewer if the stream ended first. */
    static long skip(InputStream in, long count) throws IOException {
        byte[] buffer = new byte[(int) Math.min(count, SKIP_BUFFER)];
        long skipped = 0;
        while (skipped < count) {
            int read = in.read(buffer, 0, (int) Math.min(buffer.length, count - skipped));
            if (read < 0) {
                break;
            }
            skipped += read;
        }
        return skipped;
    }

    @Override
    public long length(String partition) throws Exception {
        URI log = log(partition);
        HttpResponse<InputStream> response = get(log, "bytes=0-0");
        Http.discard(response);
        if (response.statusCode() == 206 || response.statusCode() == 416) {
            long length = contentRange(response.headers()).length();
            if (length >= 0) {
                return length;
            }
        }
        if (response.statusCode() == 200) {
            OptionalLong length = response.headers().firstValueAsLong("Content-Length");
            if (length.isPresent()) {
                return length.getAsLong();
            }
        }
        throw new IOException("GET " + Describe.safe(log) + " answered " + response.statusCode() + " without saying how long it is");
    }

    private HttpResponse<InputStream> get(URI log, String range) throws IOException, InterruptedException {
        return Http.get(client.get(), log, timeout, headers,
            request -> request.header("Range", range).header("Cache-Control", "no-cache"));
    }

    private record ContentRange(long start, long length) {
    }

    private static ContentRange contentRange(HttpHeaders headers) throws IOException {
        String header = headers.firstValue("Content-Range").orElse("");
        Matcher matcher = CONTENT_RANGE.matcher(header.strip());
        if (!matcher.matches()) {
            throw new IOException("Not a Content-Range: '" + header + "'");
        }
        String start = matcher.group(1);
        String length = matcher.group(2);
        try {
            return new ContentRange(start == null ? -1 : Long.parseLong(start), length.equals("*") ? -1 : Long.parseLong(length));
        } catch (NumberFormatException e) {
            throw new IOException("Not a Content-Range: '" + header + "'", e);
        }
    }

    private URI log(String partition) {
        URI log = logs.get(partition);
        if (log == null) {
            throw new IllegalArgumentException("No log is read as partition '" + partition + "', only " + partitions);
        }
        return log;
    }

    @Override
    public String toString() {
        return "HttpByteLog" + logs;
    }

    /** Sets up an {@link HttpByteLog}. */
    public static final class Builder {

        private final Map<String, URI> logs;
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);

        private Builder(Map<String, URI> logs) {
            Map<String, URI> copy = new LinkedHashMap<>();
            logs.forEach((partition, log) -> copy.put(Objects.requireNonNull(partition, "partition"), Objects.requireNonNull(log, "log")));
            this.logs = copy;
        }

        /**
         * The HTTP client to read with. One of the log's own unless set, which is shut down when the log
         * closes. The log follows redirects itself, so with a {@link #header} the client may not: it would
         * send the header along to other origins.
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

        /** A header evaluated fresh on each request (for example, a rotating bearer token). */
        public Builder header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        /** Dynamic headers evaluated fresh on each request. */
        public Builder headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
            return this;
        }

        /** How long a request may take. 30 seconds unless set. */
        public Builder timeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("A timeout must be positive, not " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        /** The log. */
        public HttpByteLog build() {
            return new HttpByteLog(this);
        }
    }
}
