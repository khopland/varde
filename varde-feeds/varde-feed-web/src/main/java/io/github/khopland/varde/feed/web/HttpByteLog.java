package io.github.khopland.varde.feed.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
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

    private final Map<String, URI> logs;
    private final List<String> partitions;
    private final Http.Client client;
    private final Map<String, String> headers;
    private final Duration timeout;

    private HttpByteLog(Builder builder) {
        this.logs = Map.copyOf(builder.logs);
        this.partitions = List.copyOf(builder.logs.keySet());
        this.client = new Http.Client(builder.client, builder.timeout);
        this.headers = Map.copyOf(builder.headers);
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
        HttpResponse<InputStream> response = get(log, "bytes=" + offset + "-" + (offset + max - 1));
        // Closed however the read ends: a body left open, as when a Content-Range can't be read, holds its connection.
        try (InputStream in = response.body()) {
            return switch (response.statusCode()) {
                case 206 -> {
                    long start = contentRange(response.headers()).start();
                    if (start != offset) {
                        throw new IOException("GET " + log + " sent bytes from " + start + " when asked for " + offset);
                    }
                    yield Http.body(response, max);
                }
                case 416 -> {
                    long length = contentRange(response.headers()).length();
                    if (length >= 0 && offset > length) {
                        throw new IllegalStateException("The cursor, " + offset + ", is past the end of " + log + ", " + length
                            + " bytes: was it cut or replaced? Seek partition " + partition + " to read it again");
                    }
                    yield new byte[0];
                }
                case 200 -> {
                    long skipped = in.skip(offset);
                    while (skipped < offset && in.read() >= 0) {
                        skipped++;
                    }
                    if (skipped < offset) {
                        throw new IllegalStateException("The cursor, " + offset + ", is past the end of " + log + ", " + skipped
                            + " bytes: was it cut or replaced? Seek partition " + partition + " to read it again");
                    }
                    yield in.readNBytes(max);
                }
                default -> throw Http.failed(response);
            };
        }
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
        throw new IOException("GET " + log + " answered " + response.statusCode() + " without saying how long it is");
    }

    private HttpResponse<InputStream> get(URI log, String range) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(log).timeout(timeout).header("Range", range).header("Cache-Control", "no-cache").GET();
        headers.forEach(request::header);
        return client.get().send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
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
        return new ContentRange(start == null ? -1 : Long.parseLong(start), length.equals("*") ? -1 : Long.parseLong(length));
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
        private final Map<String, String> headers = new LinkedHashMap<>();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);

        private Builder(Map<String, URI> logs) {
            Map<String, URI> copy = new LinkedHashMap<>();
            logs.forEach((partition, log) -> copy.put(Objects.requireNonNull(partition, "partition"), Objects.requireNonNull(log, "log")));
            this.logs = copy;
        }

        /** The HTTP client to read with. One of the log's own, following redirects, unless set; it is shut down when the log closes. */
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
