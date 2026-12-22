package io.github.khopland.varde.feed.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a server sends doesn't fill the memory, hold a reader, or spin it. */
class WebSourceBoundsTest {

    private static final String P = FeedSource.SINGLE;

    private StubServer server;

    @BeforeEach
    void start() throws IOException {
        server = new StubServer();
    }

    @AfterEach
    void stop() {
        server.close();
    }

    private HttpApiSource<String, Long> api(HttpOption... http) {
        return HttpApiSource.of((_, _) -> server.uri("/api"), CursorCodec.number(), 0L, (body, _) -> Page.last(List.of(body), 1L), http);
    }

    @Test
    void anApiResponseIsBounded() throws Exception {
        server.text("/api", "application/json", "æøå45");
        try (HttpApiSource<String, Long> fits = api(HttpOption.maxSize(8)); HttpApiSource<String, Long> over = api(HttpOption.maxSize(7))) {
            assertThat(fits.read(P, 0L, 10).entries()).containsExactly("æøå45");
            assertThatThrownBy(() -> over.read(P, 0L, 10)).isInstanceOf(IOException.class).hasMessageContaining("more than 7 bytes");
        }
    }

    @Test
    void aPageThatIsTooLargeIsReadInSmallerOnes() throws Exception {
        List<Integer> asked = new ArrayList<>();
        server.on("/feed", exchange -> {
            String[] query = exchange.getRequestURI().getQuery().split("[=&]");
            int limit = Integer.parseInt(query[1]);
            int after = Integer.parseInt(query[3]);
            asked.add(limit);
            String events = IntStream.rangeClosed(after + 1, Math.min(10, after + limit))
                .mapToObj(i -> """
                    {"position":%d,"id":"%s","payload":"event"}""".formatted(i, new UUID(0, i)))
                .collect(Collectors.joining(","));
            StubServer.send(exchange, 200, "application/json",
                """
                {"events":[%s],"trimmed":0,"last":10,"more":%b}""".formatted(events, after + limit < 10));
        });
        try (PublishedFeedSource<String> source = PublishedFeedSource.of(server.uri("/feed").toString(), String.class, HttpOption.maxSize(500))) {
            Page<PublishedEntry<String>, Long> page = source.read(P, 0L, 16);
            assertThat(page.entries()).extracting(PublishedEntry::position).containsExactly(1L, 2L, 3L, 4L);
            assertThat(page.more()).isTrue();
            assertThat(asked).containsExactly(16, 8, 4);
        }
        try (PublishedFeedSource<String> source = PublishedFeedSource.of(server.uri("/feed").toString(), String.class, HttpOption.maxSize(100))) {
            assertThatThrownBy(() -> source.read(P, 0L, 2)).isInstanceOf(IOException.class).hasMessageContaining("more than 100 bytes");
        }
    }

    @Test
    void anApiHeaderCannotCarryAnother() {
        assertThatThrownBy(() -> HttpOption.header("X-Tenant", "a\r\nX-Admin: true")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HttpOption.header(" ", "a")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sseReadsEveryLineEndingAndCharactersSplitAcrossChunks() throws Exception {
        server.on("/events", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            for (byte b : "\uFEFFid: 1\r\ndata: blå\r\n\r\nid: 2\rdata: b\r\rid: 3\ndata: c\ndata: d\n\nid: 4\ndata: unfinished".getBytes(StandardCharsets.UTF_8)) {
                exchange.getResponseBody().write(b);
                exchange.getResponseBody().flush();
            }
        });
        try (SseSource source = SseSource.of(server.uri("/events").toString())) {
            Page<ServerSentEvent, String> page = source.read(P, "", 10);
            assertThat(page.entries()).extracting(ServerSentEvent::data).containsExactly("blå", "b", "c\nd");
            assertThat(page.next()).isEqualTo("3");
        }
    }

    @Test
    void sseFailsOnAnEventThatIsTooLargeAfterHandingOverThoseBeforeIt() throws Exception {
        String large = "data: " + "x".repeat(2000) + "\n\n";
        server.on("/events", exchange -> StubServer.send(exchange, 200, "text/event-stream",
            (exchange.getRequestHeaders().getFirst("Last-Event-ID") == null ? "id: 1\ndata: a\n\n" : "") + large));
        server.on("/endless", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            byte[] noise = "x".repeat(8192).getBytes(StandardCharsets.UTF_8);
            while (true) {
                exchange.getResponseBody().write(noise);
            }
        });
        try (SseSource source = SseSource.of(server.uri("/events").toString(), HttpOption.maxSize(1000));
             SseSource endless = SseSource.of(server.uri("/endless").toString(), HttpOption.maxSize(100_000)).waitTime(Duration.ofMinutes(1))) {
            Page<ServerSentEvent, String> first = source.read(P, "", 10);
            assertThat(first.entries()).hasSize(1);
            assertThatThrownBy(() -> source.read(P, first.next(), 10)).isInstanceOf(IOException.class).hasMessageContaining("1000 bytes");
            assertThatThrownBy(() -> endless.read(P, "", 10)).isInstanceOf(IOException.class).hasMessageContaining("100000 bytes");
        }
    }

    @Test
    void sseSaysThereIsMoreOnlyWhenTheCursorMoved() throws Exception {
        server.text("/anonymous", "text/event-stream", "data: a\n\ndata: b\n\n").text("/named", "text/event-stream", "id: 1\ndata: a\n\nid: 2\ndata: b\n\n");
        try (SseSource anonymous = SseSource.of(server.uri("/anonymous").toString()); SseSource named = SseSource.of(server.uri("/named").toString())) {
            assertThat(anonymous.read(P, "", 1).more()).isFalse();
            assertThat(named.read(P, "", 1).more()).isTrue();
        }
    }

    @Test
    void sseMayWaitLongerForEventsThanForTheAnswer() throws Exception {
        CountDownLatch answered = new CountDownLatch(1);
        server.on("/events", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(": hi\n".getBytes(StandardCharsets.UTF_8));
            exchange.getResponseBody().flush();
            // Longer than the timeout below, which is only for being answered: nothing ever counts it down.
            await(answered, Duration.ofMillis(800));
            exchange.getResponseBody().write("id: 1\ndata: late\n\n".getBytes(StandardCharsets.UTF_8));
        }).on("/silent", _ -> await(answered, Duration.ofMinutes(1)));
        try (SseSource source = SseSource.of(server.uri("/events").toString(), HttpOption.timeout(Duration.ofMillis(500))).waitTime(Duration.ofSeconds(20));
             SseSource silent = SseSource.of(server.uri("/silent").toString(), HttpOption.timeout(Duration.ofMillis(100)))) {
            assertThat(source.read(P, "", 1).entries()).extracting(ServerSentEvent::data).containsExactly("late");
            assertThatThrownBy(() -> silent.read(P, "", 1)).hasMessageContaining("wasn't answered");
        }
    }

    private static void await(CountDownLatch latch, Duration most) {
        try {
            boolean _ = latch.await(most.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void aLogHandsBackHowFarItCameThroughALongStretchWithoutRecords() throws Exception {
        int blanks = 1024 * 1024;
        AtomicInteger reads = new AtomicInteger();
        ByteLog blank = new MemoryLog(("\n".repeat(blanks) + "a\n").getBytes(StandardCharsets.UTF_8), reads);
        LogSource<String> source = LogSource.of(blank, Framing.LINES, EntryDecoder.text()).withSizes(1024, 1024 * 1024);

        Page<LogSource.Entry<String>, Long> first = source.read(P, 0L, 10);
        assertThat(first.entries()).isEmpty();
        assertThat(first.more()).isTrue();
        assertThat(first.next()).isPositive().isLessThan(blanks);
        assertThat(reads.get()).isLessThan(100);

        List<String> found = new ArrayList<>();
        Page<LogSource.Entry<String>, Long> page = first;
        while (page.more()) {
            page = source.read(P, page.next(), 10);
            page.entries().forEach(record -> found.add(record.value()));
        }
        assertThat(found).containsExactly("a");
    }

    @Test
    void offsetsAreNeverNegative(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("log"), "a\n");
        LogSource<String> source = LogSource.of(ByteLog.file(file), Framing.LINES, EntryDecoder.text());
        assertThatThrownBy(() -> source.read(P, -1L, 10)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> source.cursors().decode("-1")).isInstanceOf(IllegalArgumentException.class);
        assertThat(source.cursors().decode("12")).isEqualTo(12);
    }

    @Test
    void aServerWithoutRangesIsReadFromTheOffset() throws Exception {
        String content = "0123456789".repeat(20_000) + "tail";
        server.text("/log", "text/plain", content).on("/chunked", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(content.getBytes(StandardCharsets.UTF_8));
        });
        for (String path : List.of("/log", "/chunked")) {
            ByteLog log = ByteLog.http(server.uri(path).toString());
            assertThat(log.read(200_000, 100)).asString(StandardCharsets.UTF_8).isEqualTo("tail");
            assertThat(log.read(200_004, 100)).isEmpty();
            assertThatThrownBy(() -> log.read(200_005, 100)).isInstanceOf(IllegalStateException.class).hasMessageContaining("past the end");
            log.close();
        }
    }

    @Test
    void recordsAreToldApartAndThoseCutShortAreSkipped(@TempDir Path dir) throws Exception {
        Path lines = Files.writeString(dir.resolve("lines"), "a\r\n\n  \n  b\nhalf");
        LogSource<String> ndjson = LogSource.of(ByteLog.file(lines), Framing.LINES, EntryDecoder.text());
        assertThat(ndjson.read(P, 0L, 10).entries()).extracting(LogSource.Entry::value).containsExactly("a", "  b");
        assertThat(ndjson.latest(P)).isEqualTo(ndjson.read(P, 0L, 10).next()).isEqualTo(Files.size(lines) - 4);

        Path sequence = Files.writeString(dir.resolve("seq"), "junk\u001e{1}\n\u001e{cut\u001e\u001e {2} \n\u001e{half");
        for (int chunk : List.of(1, 7, 1024)) {
            LogSource<String> seq = LogSource.of(ByteLog.file(sequence), Framing.JSON_SEQ, EntryDecoder.text()).withSizes(chunk, 1024);
            Page<LogSource.Entry<String>, Long> page = seq.read(P, 0L, 10);
            assertThat(page.entries()).extracting(LogSource.Entry::value).containsExactly("{1}", "{2}");
            assertThat(page.next()).isEqualTo(seq.latest(P)).isEqualTo(Files.size(sequence) - 6);
        }
        Files.writeString(sequence, "\n", java.nio.file.StandardOpenOption.APPEND);
        LogSource<String> seq = LogSource.of(ByteLog.file(sequence), Framing.JSON_SEQ, EntryDecoder.text());
        assertThat(seq.read(P, 0L, 10).entries()).hasSize(3);
        assertThat(seq.latest(P)).isEqualTo(Files.size(sequence));
        assertThatThrownBy(() -> seq.withSizes(2, 3).read(P, 5L, 10)).hasMessageContaining("No record ends");
        assertThatThrownBy(() -> seq.read(P, 1000L, 10)).hasMessageContaining("past the end");
    }

    @Test
    void aLogIsReadByRange() throws Exception {
        byte[] content = "a\nb\n".getBytes(StandardCharsets.UTF_8);
        server.on("/log", exchange -> {
            String[] range = exchange.getRequestHeaders().getFirst("Range").substring(6).split("-");
            int from = Integer.parseInt(range[0]);
            boolean within = from < content.length;
            byte[] body = within ? Arrays.copyOfRange(content, from, Math.min(content.length, Integer.parseInt(range[1]) + 1)) : new byte[0];
            exchange.getResponseHeaders().set("Content-Range",
                "bytes " + (within ? from + "-" + (from + body.length - 1) : "*") + "/" + content.length);
            exchange.sendResponseHeaders(within ? 206 : 416, within ? body.length : -1);
            exchange.getResponseBody().write(body);
        });
        try (ByteLog log = ByteLog.http(server.uri("/log").toString())) {
            assertThat(log.length()).isEqualTo(4);
            assertThat(log.read(2, 100)).asString(StandardCharsets.UTF_8).isEqualTo("b\n");
            assertThat(log.read(4, 100)).isEmpty();
            assertThatThrownBy(() -> log.read(5, 100)).isInstanceOf(IllegalStateException.class).hasMessageContaining("past the end");
            assertThat(LogSource.of(log, Framing.LINES, EntryDecoder.text()).latest(P)).isEqualTo(4);
        }
    }

    private record MemoryLog(byte[] bytes, AtomicInteger reads) implements ByteLog {

        @Override
        public byte[] read(long offset, int max) {
            reads.incrementAndGet();
            int from = (int) Math.min(offset, bytes.length);
            return Arrays.copyOfRange(bytes, from, Math.min(bytes.length, from + max));
        }

        @Override
        public long length() {
            return bytes.length;
        }
    }
}
