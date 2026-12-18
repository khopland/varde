package io.github.khopland.varde.feed.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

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

    private HttpApiSource.Builder<String, Long> api() {
        return HttpApiSource.builder((_, _) -> server.uri("/api"), CursorCodec.number(), 0L, (body, _) -> Page.last(List.of(body), 1L));
    }

    @Test
    void anApiResponseIsBounded() throws Exception {
        server.text("/api", "application/json", "æøå45");
        try (HttpApiSource<String, Long> fits = api().maxResponseSize(8).build(); HttpApiSource<String, Long> over = api().maxResponseSize(7).build()) {
            assertThat(fits.read(P, 0L, 10).entries()).containsExactly("æøå45");
            assertThatThrownBy(() -> over.read(P, 0L, 10)).isInstanceOf(IOException.class).hasMessageContaining("more than 7 bytes");
        }
    }

    @Test
    void anApiHeaderCannotCarryAnother() {
        assertThatThrownBy(() -> api().header("X-Tenant", "a\r\nX-Admin: true")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> api().header(" ", "a")).isInstanceOf(IllegalArgumentException.class);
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
        try (SseSource source = SseSource.builder(server.uri("/events")).build()) {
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
        try (SseSource source = SseSource.builder(server.uri("/events")).maxEventSize(1000).build();
             SseSource endless = SseSource.builder(server.uri("/endless")).waitTime(Duration.ofMinutes(1)).maxEventSize(100_000).build()) {
            Page<ServerSentEvent, String> first = source.read(P, "", 10);
            assertThat(first.entries()).hasSize(1);
            assertThatThrownBy(() -> source.read(P, first.next(), 10)).isInstanceOf(IOException.class).hasMessageContaining("1000 bytes");
            assertThatThrownBy(() -> endless.read(P, "", 10)).isInstanceOf(IOException.class).hasMessageContaining("100000 bytes");
        }
    }

    @Test
    void sseSaysThereIsMoreOnlyWhenTheCursorMoved() throws Exception {
        server.text("/anonymous", "text/event-stream", "data: a\n\ndata: b\n\n").text("/named", "text/event-stream", "id: 1\ndata: a\n\nid: 2\ndata: b\n\n");
        try (SseSource anonymous = SseSource.builder(server.uri("/anonymous")).build(); SseSource named = SseSource.builder(server.uri("/named")).build()) {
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
        try (SseSource source = SseSource.builder(server.uri("/events")).timeout(Duration.ofMillis(500)).waitTime(Duration.ofSeconds(20)).build();
             SseSource silent = SseSource.builder(server.uri("/silent")).timeout(Duration.ofMillis(100)).build()) {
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
        LogSource<String> source = LogSource.builder(blank, Framing.lines(), EntryDecoder.text()).chunkSize(1024).build();

        Page<Framed<String>, Long> first = source.read(P, 0L, 10);
        assertThat(first.entries()).isEmpty();
        assertThat(first.more()).isTrue();
        assertThat(first.next()).isPositive().isLessThan(blanks);
        assertThat(reads.get()).isLessThan(100);

        List<String> found = new ArrayList<>();
        Page<Framed<String>, Long> page = first;
        while (page.more()) {
            page = source.read(P, page.next(), 10);
            page.entries().forEach(record -> found.add(record.value()));
        }
        assertThat(found).containsExactly("a");
    }

    @Test
    void offsetsAreNeverNegative(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("log"), "a\n");
        ByteLog log = ByteLog.file(file);
        LogSource<String> source = LogSource.builder(log, Framing.lines(), EntryDecoder.text()).build();
        assertThatThrownBy(() -> source.read(P, -1L, 10)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> source.cursors().decode("-1")).isInstanceOf(IllegalArgumentException.class);
        assertThat(source.cursors().decode("12")).isEqualTo(12);
        assertThatThrownBy(() -> log.read(P, -1, 10)).isInstanceOf(IllegalArgumentException.class);
        HttpByteLog http = HttpByteLog.builder(server.uri("/log")).build();
        assertThatThrownBy(() -> http.read(P, -1, 10)).isInstanceOf(IllegalArgumentException.class);
        http.close();
        assertThat(server.requests()).isEmpty();
    }

    @Test
    void aServerWithoutRangesIsReadFromTheOffset() throws Exception {
        String content = "0123456789".repeat(20_000) + "tail";
        server.text("/log", "text/plain", content).on("/chunked", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(content.getBytes(StandardCharsets.UTF_8));
        });
        for (String path : List.of("/log", "/chunked")) {
            HttpByteLog log = HttpByteLog.builder(server.uri(path)).build();
            assertThat(log.read(P, 200_000, 100)).asString(StandardCharsets.UTF_8).isEqualTo("tail");
            assertThat(log.read(P, 200_004, 100)).isEmpty();
            assertThatThrownBy(() -> log.read(P, 200_005, 100)).isInstanceOf(IllegalStateException.class).hasMessageContaining("past the end");
            log.close();
        }
    }

    @Test
    void skippingReadsInBlocks() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        InputStream in = new ByteArrayInputStream(new byte[1_000_000]) {
            @Override
            public synchronized int read(byte[] bytes, int offset, int length) {
                reads.incrementAndGet();
                return super.read(bytes, offset, length);
            }

            @Override
            public synchronized int read() {
                throw new AssertionError("read a single byte");
            }
        };
        assertThat(HttpByteLog.skip(in, 999_990)).isEqualTo(999_990);
        assertThat(HttpByteLog.skip(in, 100)).isEqualTo(10);
        assertThat(reads.get()).isLessThan(50);
    }

    private record MemoryLog(byte[] bytes, AtomicInteger reads) implements ByteLog {

        @Override
        public byte[] read(String partition, long offset, int max) {
            reads.incrementAndGet();
            int from = (int) Math.min(offset, bytes.length);
            return Arrays.copyOfRange(bytes, from, Math.min(bytes.length, from + max));
        }

        @Override
        public long length(String partition) {
            return bytes.length;
        }
    }
}
