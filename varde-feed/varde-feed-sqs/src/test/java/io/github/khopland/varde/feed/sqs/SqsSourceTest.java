package io.github.khopland.varde.feed.sqs;

import java.lang.reflect.Proxy;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import io.github.khopland.varde.feed.source.Delivery;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResponse;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqsSourceTest {

    @Test
    void receivesAcksAndNacksMessages() throws Exception {
        List<String> deleted = new ArrayList<>();
        List<String> released = new ArrayList<>();

        SqsClient fakeSqs = (SqsClient) Proxy.newProxyInstance(
            SqsClient.class.getClassLoader(),
            new Class<?>[] { SqsClient.class },
            (proxy, method, args) -> switch (method.getName()) {
                case "receiveMessage" -> ReceiveMessageResponse.builder()
                    .messages(
                        Message.builder().messageId("m1").receiptHandle("r1").body("hello").build(),
                        Message.builder().messageId("m2").receiptHandle("r2").body("world").build()
                    ).build();
                case "deleteMessageBatch" -> {
                    DeleteMessageBatchRequest req;
                    if (args[0] instanceof DeleteMessageBatchRequest r) {
                        req = r;
                    } else {
                        DeleteMessageBatchRequest.Builder b = DeleteMessageBatchRequest.builder();
                        @SuppressWarnings("unchecked")
                        java.util.function.Consumer<DeleteMessageBatchRequest.Builder> c =
                            (java.util.function.Consumer<DeleteMessageBatchRequest.Builder>) args[0];
                        c.accept(b);
                        req = b.build();
                    }
                    req.entries().forEach(e -> deleted.add(e.receiptHandle()));
                    yield DeleteMessageBatchResponse.builder().build();
                }
                case "changeMessageVisibilityBatch" -> {
                    ChangeMessageVisibilityBatchRequest req;
                    if (args[0] instanceof ChangeMessageVisibilityBatchRequest r) {
                        req = r;
                    } else {
                        ChangeMessageVisibilityBatchRequest.Builder b = ChangeMessageVisibilityBatchRequest.builder();
                        @SuppressWarnings("unchecked")
                        java.util.function.Consumer<ChangeMessageVisibilityBatchRequest.Builder> c =
                            (java.util.function.Consumer<ChangeMessageVisibilityBatchRequest.Builder>) args[0];
                        c.accept(b);
                        req = b.build();
                    }
                    req.entries().forEach(e -> released.add(e.receiptHandle()));
                    yield ChangeMessageVisibilityBatchResponse.builder().build();
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (SqsSource<String> source = SqsSource.builder(fakeSqs, "https://sqs.eu-north-1.amazonaws.com/123/orders")
            .decode(Message::body)
            .lanes(2)
            .build()) {
            source.open();
            assertThat(source.partitions()).containsExactly("0", "1");

            List<Delivery<String, String>> batch = source.receive("0", 10);
            assertThat(batch).extracting(Delivery::entry).containsExactly("hello", "world");
            assertThat(batch).extracting(Delivery::receipt).containsExactly("r1", "r2");

            source.ack("0", List.of("r1"));
            source.nack("0", List.of("r2"));
            assertThat(deleted).containsExactly("r1");
            assertThat(released).containsExactly("r2");
        }
    }

    @Test
    void receiveGathersAPageFromSeveralCallsAndSkipsUndecodableMessages() throws Exception {
        Deque<Message> queue = new ArrayDeque<>();
        IntStream.range(0, 25).forEach(i -> queue.add(Message.builder()
            .messageId("m" + i).receiptHandle("r" + i).body(i == 3 ? "bad" : "ok-" + i).build()));
        List<Integer> waits = new ArrayList<>();
        List<Integer> asked = new ArrayList<>();

        SqsClient fakeSqs = (SqsClient) Proxy.newProxyInstance(
            SqsClient.class.getClassLoader(),
            new Class<?>[] { SqsClient.class },
            (proxy, method, args) -> switch (method.getName()) {
                case "receiveMessage" -> {
                    ReceiveMessageRequest req = (ReceiveMessageRequest) args[0];
                    waits.add(req.waitTimeSeconds());
                    asked.add(req.maxNumberOfMessages());
                    List<Message> out = new ArrayList<>();
                    while (out.size() < req.maxNumberOfMessages() && !queue.isEmpty()) {
                        out.add(queue.poll());
                    }
                    yield ReceiveMessageResponse.builder().messages(out).build();
                }
                case "close" -> null;
                default -> throw new UnsupportedOperationException(method.getName());
            }
        );

        try (SqsSource<String> source = SqsSource.builder(fakeSqs, "https://sqs.eu-north-1.amazonaws.com/123/orders")
            .decode(m -> {
                if (m.body().equals("bad")) {
                    throw new IllegalArgumentException("not json");
                }
                return m.body();
            })
            .build()) {
            source.open();
            List<Delivery<String, String>> page = source.receive("0", 100);
            // 25 messages in calls of 10, 10, 10 (the last gives 5, so receiving stops)
            assertThat(page).hasSize(25);
            assertThat(page.stream().filter(d -> !d.decoded()).map(Delivery::receipt)).containsExactly("r3");
            assertThat(asked).containsExactly(10, 10, 10);
            assertThat(waits).containsExactly(10, 0, 0);

            assertThat(source.receive("0", 5)).isEmpty();
            assertThat(asked).endsWith(5);
        }
    }

    /** Gives out 35 messages; remembers what is deleted and released, and fails the calls it is told to. */
    private static final class FakeQueue {
        private final Deque<Message> queue = new ArrayDeque<>();
        private final List<String> deleted = new ArrayList<>();
        private final List<String> released = new ArrayList<>();
        private int failReceive = -1;
        private int failBatch = -1;
        private int receives;
        private int batches;

        FakeQueue() {
            IntStream.range(0, 35).forEach(i -> queue.add(Message.builder().messageId("m" + i).receiptHandle("r" + i).body("b" + i).build()));
        }

        @SuppressWarnings("unchecked")
        SqsClient client() {
            return (SqsClient) Proxy.newProxyInstance(SqsClient.class.getClassLoader(), new Class<?>[] { SqsClient.class },
                (_, method, args) -> switch (method.getName()) {
                    case "receiveMessage" -> {
                        if (receives++ == failReceive) {
                            throw new IllegalArgumentException("throttled");
                        }
                        List<Message> out = new ArrayList<>();
                        while (out.size() < ((ReceiveMessageRequest) args[0]).maxNumberOfMessages() && !queue.isEmpty()) {
                            out.add(queue.poll());
                        }
                        yield ReceiveMessageResponse.builder().messages(out).build();
                    }
                    case "deleteMessageBatch" -> {
                        failIfToldTo();
                        DeleteMessageBatchRequest.Builder request = DeleteMessageBatchRequest.builder();
                        ((Consumer<DeleteMessageBatchRequest.Builder>) args[0]).accept(request);
                        request.build().entries().forEach(entry -> deleted.add(entry.receiptHandle()));
                        yield DeleteMessageBatchResponse.builder().build();
                    }
                    case "changeMessageVisibilityBatch" -> {
                        failIfToldTo();
                        ChangeMessageVisibilityBatchRequest.Builder request = ChangeMessageVisibilityBatchRequest.builder();
                        ((Consumer<ChangeMessageVisibilityBatchRequest.Builder>) args[0]).accept(request);
                        request.build().entries().forEach(entry -> released.add(entry.receiptHandle()));
                        yield ChangeMessageVisibilityBatchResponse.builder().build();
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        }

        private void failIfToldTo() {
            if (batches++ == failBatch) {
                throw new IllegalArgumentException("throttled");
            }
        }
    }

    private static List<String> receipts(int from, int to) {
        return IntStream.range(from, to).mapToObj(i -> "r" + i).toList();
    }

    @Test
    void rejectDeletesUnlessLeftToTheRedrivePolicy() {
        FakeQueue fake = new FakeQueue();
        SqsSource.builder(fake.client(), "https://queue").leaveRejectedToRedrive().decode(Message::body).build().reject("0", List.of("r1"));
        assertThat(fake.deleted).isEmpty();
        assertThat(fake.released).isEmpty();
        SqsSource.builder(fake.client(), "https://queue").build().reject("0", List.of("r1"));
        assertThat(fake.deleted).containsExactly("r1");
    }

    @Test
    void aReceiveThatFailsHalfwayGivesBackWhatItGot() {
        FakeQueue fake = new FakeQueue();
        fake.failReceive = 2;
        SqsSource<Message> source = SqsSource.builder(fake.client(), "https://queue").build();
        assertThatThrownBy(() -> source.receive("0", 35)).isInstanceOf(IllegalArgumentException.class).hasMessage("throttled");
        assertThat(fake.released).isEqualTo(receipts(0, 20));
    }

    @Test
    void aBatchThatFailsDoesNotKeepTheOthersFromBeingSettled() {
        FakeQueue acking = new FakeQueue();
        acking.failBatch = 1;
        assertThatThrownBy(() -> SqsSource.builder(acking.client(), "https://queue").build().ack("0", receipts(0, 35)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("10 message(s)").hasRootCauseMessage("throttled");
        assertThat(acking.deleted).hasSize(25).doesNotContain("r10", "r19").contains("r9", "r20", "r34");

        FakeQueue nacking = new FakeQueue();
        nacking.failBatch = 0;
        assertThatThrownBy(() -> SqsSource.builder(nacking.client(), "https://queue").build().nack("0", receipts(0, 35)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("10 message(s)");
        assertThat(nacking.released).isEqualTo(receipts(10, 35));
    }
}
