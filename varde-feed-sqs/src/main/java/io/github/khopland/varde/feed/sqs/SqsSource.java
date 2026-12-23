package io.github.khopland.varde.feed.sqs;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

/**
 * An Amazon SQS queue as a feed: messages are received on a number of lanes across the cluster,
 * and deleted once the tasks made from them have committed; a batch whose tasks didn't commit is
 * made visible again at once.
 *
 * <pre>{@code
 * public class OrdersFeed implements FeedHandler<Order> {
 *     @Override public FeedSource source() {
 *         return SqsSource.of(sqs, queueUrl).lanes(4).map(message -> json.readValue(message.body(), Order.class));
 *     }
 *
 *     @Override public void onEntry(Order order, FeedContext ctx) {
 *         ctx.push(OrdersHandler.class, order.id(), order);
 *     }
 * }
 * }</pre>
 *
 * <p>A receive gathers up to the feed's page size in calls of at most 10 messages, SQS's limit: the first
 * long-polls for up to the wait time, and as long as the queue gives all that is asked for, more calls are made at
 * once. The queue's visibility timeout, or the one given here, must be longer than a receive, its push and its
 * commit take, or a message can be received twice at once. A message whose deletion fails after its tasks
 * committed is received again after that timeout: give the tasks a dedup key from the message, and make handlers
 * idempotent. On a FIFO queue, SQS keeps a message group's messages from being received while one of them is, so a
 * group's messages are pushed in order whatever the lanes.
 *
 * <p>If the function given to {@link #map} fails for a message, the feed's {@link
 * io.github.khopland.varde.feed.PoisonPolicy} decides. A halted message is made visible again at once. A rejected
 * one ({@code DEAD_LETTER}, or a skip) is deleted, as SQS has no way to send a single message to the dead-letter
 * queue.
 *
 * @param queueUrl               the queue's URL
 * @param lanes                  how many receivers read the queue at once across the cluster: one unless set
 * @param waitTime               how long a receive waits for a message (SQS long polling): 0 to 20 seconds, 10 unless set
 * @param visibilityTimeout      how long a received message stays hidden, in whole seconds, or null for the queue's
 *                               own visibility timeout
 * @param leaveRejectedToRedrive leaves rejected messages hidden instead of deleting them. They come back after the
 *                               visibility timeout, and are rejected again, until the queue's redrive policy moves
 *                               them to its dead-letter queue after {@code maxReceiveCount} receives. Set it only on
 *                               a queue with such a policy: on any other a message that can't be taken keeps coming
 *                               back, whatever the poison policy or an operator's skip says
 */
@Experimental
public record SqsSource(SqsClient client, String queueUrl, int lanes, Duration waitTime, @Nullable Duration visibilityTimeout,
                        boolean leaveRejectedToRedrive) implements AckSource<Message, String> {

    /** The most messages SQS gives in one receive, and takes in one batch. */
    private static final int BATCH = 10;

    public SqsSource {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(queueUrl, "queueUrl");
        if (lanes < 1 || waitTime.isNegative() || waitTime.compareTo(Duration.ofSeconds(20)) > 0) {
            throw new IllegalArgumentException("A queue has at least one lane, not " + lanes + ", and SQS waits 0 to 20 seconds, not " + waitTime);
        }
        if (visibilityTimeout != null && (visibilityTimeout.toSeconds() < 1 || visibilityTimeout.compareTo(Duration.ofHours(12)) > 0)) {
            throw new IllegalArgumentException("SQS hides a message for 1 second to 12 hours, not " + visibilityTimeout);
        }
    }

    /** The queue at this URL. */
    public static SqsSource of(SqsClient client, String queueUrl) {
        return new SqsSource(client, queueUrl, 1, Duration.ofSeconds(10), null, false);
    }

    public SqsSource lanes(int lanes) {
        return new SqsSource(client, queueUrl, lanes, waitTime, visibilityTimeout, leaveRejectedToRedrive);
    }

    public SqsSource waitTime(Duration waitTime) {
        return new SqsSource(client, queueUrl, lanes, waitTime, visibilityTimeout, leaveRejectedToRedrive);
    }

    public SqsSource visibilityTimeout(@Nullable Duration timeout) {
        return new SqsSource(client, queueUrl, lanes, waitTime, timeout, leaveRejectedToRedrive);
    }

    public SqsSource leaveRejectedToRedrive(boolean leave) {
        return new SqsSource(client, queueUrl, lanes, waitTime, visibilityTimeout, leave);
    }

    /** {@code SQS queue <its URL>}. */
    @Override
    public String description() {
        return "SQS queue " + queueUrl;
    }

    @Override
    public List<String> partitions() {
        return AckSource.lanes(lanes);
    }

    /**
     * Receives up to {@code max} messages: ten, then twice as many as the time before while SQS gives all that is
     * asked for. If a call fails, what the others gave is made visible again at once, and the receive fails.
     */
    @Override
    public List<Delivery<Message, String>> receive(String lane, int max) throws Exception {
        List<Message> received = new ArrayList<>();
        int asked = 0;
        for (int calls = 1; asked < max && received.size() == asked; calls *= 2) {
            Duration wait = asked == 0 ? waitTime : Duration.ZERO;
            List<Callable<List<Message>>> round = new ArrayList<>();
            for (; round.size() < calls && asked < max; asked += BATCH) {
                int count = Math.min(BATCH, max - asked);
                round.add(() -> receive(count, wait));
            }
            asked = Math.min(asked, max);
            Throwable failure = null;
            for (Future<List<Message>> call : atOnce(round)) {
                if (call.state() == Future.State.SUCCESS) {
                    received.addAll(call.resultNow());
                } else {
                    failure = call.exceptionNow();
                }
            }
            if (failure != null) {
                try {
                    nack(lane, received.stream().map(Message::receiptHandle).toList());
                } catch (RuntimeException e) {
                    failure.addSuppressed(e);
                }
                throw new IllegalStateException("Receiving from " + queueUrl + " failed: " + failure.getMessage(), failure);
            }
        }
        return received.stream().map(message -> Delivery.of(message, message.receiptHandle())).toList();
    }

    private List<Message> receive(int count, Duration wait) {
        ReceiveMessageRequest.Builder request = ReceiveMessageRequest.builder().queueUrl(queueUrl).maxNumberOfMessages(count)
            .waitTimeSeconds((int) wait.toSeconds())
            .messageAttributeNames("All").messageSystemAttributeNames(MessageSystemAttributeName.ALL);
        if (visibilityTimeout != null) {
            request.visibilityTimeout((int) visibilityTimeout.toSeconds());
        }
        return client.receiveMessage(request.build()).messages();
    }

    /** Deletes the messages, or leaves them to the queue's redrive policy if set to. */
    @Override
    public void reject(String lane, List<String> receipts) throws Exception {
        if (!leaveRejectedToRedrive) {
            ack(lane, receipts);
        }
    }

    /**
     * Deletes the messages.
     *
     * @throws IllegalStateException if SQS didn't delete some of them, after deleting the others
     */
    @Override
    public void ack(String lane, List<String> receipts) throws Exception {
        settle("delete", receipts, batch -> client.deleteMessageBatch(request -> request.queueUrl(queueUrl).entries(
            numbered(batch, (id, receipt) -> DeleteMessageBatchRequestEntry.builder().id(id).receiptHandle(receipt).build()))).failed());
    }

    /** Makes the messages visible again at once. */
    @Override
    public void nack(String lane, List<String> receipts) throws Exception {
        settle("release", receipts, batch -> client.changeMessageVisibilityBatch(request -> request.queueUrl(queueUrl).entries(
            numbered(batch, (id, receipt) ->
                ChangeMessageVisibilityBatchRequestEntry.builder().id(id).receiptHandle(receipt).visibilityTimeout(0).build()))).failed());
    }

    private static <T> List<T> numbered(List<String> batch, BiFunction<String, String, T> entry) {
        return IntStream.range(0, batch.size()).mapToObj(i -> entry.apply(String.valueOf(i), batch.get(i))).toList();
    }

    /** Sends every batch, then fails if SQS didn't do it for some of the messages. */
    private void settle(String verb, List<String> receipts, Function<List<String>, List<BatchResultErrorEntry>> send) throws InterruptedException {
        List<Callable<List<String>>> batches = new ArrayList<>();
        for (int from = 0; from < receipts.size(); from += BATCH) {
            List<String> batch = receipts.subList(from, Math.min(receipts.size(), from + BATCH));
            batches.add(() -> {
                try {
                    return send.apply(batch).stream().map(error -> error.code() + ": " + error.message()).toList();
                } catch (RuntimeException e) {
                    return Collections.nCopies(batch.size(), String.valueOf(e.getMessage()));
                }
            });
        }
        List<String> failed = atOnce(batches).stream().flatMap(batch -> batch.resultNow().stream()).toList();
        if (!failed.isEmpty()) {
            throw new IllegalStateException(
                "SQS didn't " + verb + " " + failed.size() + " message(s) of " + queueUrl + ": " + failed.stream().distinct().toList());
        }
    }

    private static <T> List<Future<T>> atOnce(List<Callable<T>> calls) throws InterruptedException {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            return threads.invokeAll(calls);
        }
    }
}
