package io.github.khopland.varde.feed.sqs;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.feed.source.Delivery;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResponse;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import static org.assertj.core.api.Assertions.assertThat;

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
}
