package io.github.khopland.varde.feed.nats;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;
import io.github.khopland.varde.feed.test.CursorSourceTck;

import io.nats.client.Connection;
import io.nats.client.Nats;
import io.nats.client.api.PublishAck;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SuppressWarnings("resource")
class NatsFeedsTest extends CursorSourceTck<JetStreamMessage, Long> {

    private static final GenericContainer<?> NATS = new GenericContainer<>("nats:2.12-alpine")
        .withCommand("-js")
        .withExposedPorts(4222)
        .waitingFor(Wait.forLogMessage(".*Listening for client connections.*", 1));

    private Connection connection;
    private String stream;

    @BeforeAll
    static void startBroker() {
        Assumptions.assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is required for the NATS feed tests");
        NATS.start();
    }

    @AfterAll
    static void stopBroker() {
        NATS.stop();
    }

    @AfterEach
    void closeConnection() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }

    @Override
    protected @NonNull CursorSource<JetStreamMessage, Long> newSource() throws Exception {
        startStream();
        return JetStreamSource.builder(connection, stream).build();
    }

    @Override
    protected @NonNull List<String> append(@NonNull CursorSource<JetStreamMessage, Long> source, @NonNull String partition, int count) throws Exception {
        return publish(stream + ".events", count);
    }

    @Override
    protected @NonNull String id(JetStreamMessage entry) {
        return Long.toString(entry.sequence());
    }

    @Test
    void readsBackwardNewestFirstInPagesWithoutSkippingOrDuplicating() throws Exception {
        try (CursorSource<JetStreamMessage, Long> source = newSource()) {
            source.open();
            append(source, JetStreamSource.PARTITION, 5);
            ReverseCursorSource<JetStreamMessage, Long> reverse = (ReverseCursorSource<JetStreamMessage, Long>) source;

            long latest = reverse.latest(JetStreamSource.PARTITION);
            Page<JetStreamMessage, Long> first = reverse.readBackward(JetStreamSource.PARTITION, latest, 2);
            assertThat(sequences(first)).containsExactly(5L, 4L);
            assertThat(first.next()).isEqualTo(4L);
            assertThat(first.more()).isTrue();

            Page<JetStreamMessage, Long> second = reverse.readBackward(JetStreamSource.PARTITION, first.next(), 2);
            assertThat(sequences(second)).containsExactly(3L, 2L);
            assertThat(second.next()).isEqualTo(2L);
            assertThat(second.more()).isTrue();

            Page<JetStreamMessage, Long> last = reverse.readBackward(JetStreamSource.PARTITION, second.next(), 2);
            assertThat(sequences(last)).containsExactly(1L);
            assertThat(last.next()).isEqualTo(1L);
            assertThat(last.more()).isFalse();
        }
    }

    @Test
    void subjectFilterReadsMatchingMessagesAndKeepsTheirStreamSequences() throws Exception {
        try (CursorSource<JetStreamMessage, Long> ignored = newSource()) {
            publish(stream + ".orders", 1);
            publish(stream + ".other", 1);
            publish(stream + ".orders", 1);
            publish(stream + ".orders", 1);
            try (JetStreamSource source = JetStreamSource.builder(connection, stream)
                .subjectFilter(stream + ".orders")
                .build()) {
                source.open();
                Page<JetStreamMessage, Long> page = source.read(JetStreamSource.PARTITION, source.beginning(JetStreamSource.PARTITION), 10);
                assertThat(sequences(page)).containsExactly(1L, 3L, 4L);
                assertThat(page.next()).isEqualTo(5L);
                assertThat(page.more()).isFalse();
            }
        }
    }

    @Test
    void deletedMessagesAreSkipped() throws Exception {
        try (CursorSource<JetStreamMessage, Long> source = newSource()) {
            source.open();
            List<String> ids = append(source, JetStreamSource.PARTITION, 3);
            connection.jetStreamManagement().deleteMessage(stream, 2);

            Page<JetStreamMessage, Long> page = source.read(JetStreamSource.PARTITION, 1L, 10);
            assertThat(ids).containsExactly("1", "2", "3");
            assertThat(sequences(page)).containsExactly(1L, 3L);
            assertThat(page.next()).isEqualTo(4L);
        }
    }

    @Test
    void rejectsStreamsWithoutLimitsRetention() throws Exception {
        startStream();
        String workQueue = "WQ" + UUID.randomUUID().toString().replace("-", "").toUpperCase(Locale.ROOT);
        connection.jetStreamManagement().addStream(StreamConfiguration.builder()
            .name(workQueue)
            .subjects(workQueue + ".>")
            .retentionPolicy(RetentionPolicy.WorkQueue)
            .storageType(StorageType.Memory)
            .build());

        try (JetStreamSource source = JetStreamSource.builder(connection, workQueue).build()) {
            assertThatThrownBy(source::partitions)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Limits retention");
        }
    }

    @Test
    void sinkPublishesBodyHeadersAndStableMessageId() throws Exception {
        startStream();
        NatsSink<String> sink = NatsSink.subject(connection, stream + ".events");
        FeedEvent<String> event = new FeedEvent<>("order-events", 2, UUID.randomUUID(), "order-1", "paid", "text",
            "paid".getBytes(StandardCharsets.UTF_8), java.time.Instant.parse("2026-12-21T10:00:00Z"),
            java.time.Instant.parse("2026-12-21T10:00:01Z"));
        sink.send(List.of(event));

        io.nats.client.api.MessageInfo saved = connection.jetStreamManagement().getMessage(stream, 1);
        Headers headers = saved.getHeaders();
        assertThat(new String(saved.getData(), StandardCharsets.UTF_8)).isEqualTo("paid");
        assertThat(headers.getFirst(NatsSink.EVENT_ID_HEADER)).isEqualTo(event.id().toString());
        assertThat(headers.getFirst(NatsSink.FEED_HEADER)).isEqualTo("order-events");
        assertThat(headers.getFirst(NatsSink.POSITION_HEADER)).isEqualTo("2");

        PublishAck repeated = connection.jetStream().publish(NatsMessage.builder()
            .subject(stream + ".events")
            .headers(new Headers().put(NatsSink.EVENT_ID_HEADER, List.of(event.id().toString())))
            .data("paid")
            .build());
        assertThat(repeated.isDuplicate()).isTrue();
        sink.close();
    }

    private void startStream() throws Exception {
        connection = Nats.connect(NATS.getHost() + ":" + NATS.getMappedPort(4222));
        stream = "V" + UUID.randomUUID().toString().replace("-", "").toUpperCase(Locale.ROOT);
        connection.jetStreamManagement().addStream(StreamConfiguration.builder()
            .name(stream)
            .subjects(stream + ".>")
            .storageType(StorageType.Memory)
            .duplicateWindow(Duration.ofMinutes(10))
            .build());
    }

    private List<String> publish(String subject, int count) throws Exception {
        List<String> sequences = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            PublishAck ack = connection.jetStream().publish(NatsMessage.builder()
                .subject(subject)
                .data("v" + i)
                .build());
            sequences.add(Long.toString(ack.getSeqno()));
        }
        return sequences;
    }

    private static List<Long> sequences(Page<JetStreamMessage, Long> page) {
        return page.entries().stream().map(JetStreamMessage::sequence).toList();
    }
}
