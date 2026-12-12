package io.github.khopland.varde.feed.sqs;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.IntStream;

import io.github.khopland.varde.feed.source.AckSource;
import io.github.khopland.varde.feed.source.Delivery;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * SqsSource<Order> orders = SqsSource.builder(sqs, queueUrl)
 *     .decode(message -> json.readValue(message.body(), Order.class))
 *     .lanes(4)
 *     .build();
 * Feeds.of(Feed.builder("orders", orders)
 *     .into(ORDERS, order -> Creation.of(order.id(), order).withDedupKey(order.id()))
 *     .build());
 * }</pre>
 *
 * <p>A receive gathers up to the feed's page size in calls of at most 10 messages, SQS's limit:
 * the first long-polls for up to {@linkplain Builder#waitTime the wait time}, the rest don't wait
 * and stop once the queue gives less than asked for. The queue's visibility timeout, or the one given
 * here, must be longer than a receive, its push and its commit take, or a message can be received
 * twice at once. A message whose deletion fails after its tasks committed is received again after
 * that timeout: give the tasks a dedup key from the message, and make handlers idempotent. On a
 * FIFO queue, SQS keeps a message group's messages from being received while one of them is, so
 * a group's messages are pushed in order whatever the lanes.
 *
 * <p>A message that can't be decoded, or whose filter or route throws, is left hidden rather than
 * made visible again: it comes back after the visibility timeout, and the queue's redrive policy
 * moves it to its dead-letter queue after {@code maxReceiveCount} receives. Without a redrive
 * policy it keeps coming back.
 *
 * @param <E> what a message becomes
 */
public final class SqsSource<E> implements AckSource<E, String> {

    /** The most messages SQS gives in one receive, and takes in one batch. */
    public static final int MAX_BATCH = 10;

    private static final Logger LOGGER = LoggerFactory.getLogger(SqsSource.class);

    private final SqsClient client;
    private final String queueUrl;
    private final Function<Message, E> decode;
    private final int lanes;
    private final Duration waitTime;
    private final @Nullable Duration visibilityTimeout;

    private SqsSource(Builder<E> builder) {
        this.client = builder.client;
        this.queueUrl = builder.queueUrl;
        this.decode = builder.decode;
        this.lanes = builder.lanes;
        this.waitTime = builder.waitTime;
        this.visibilityTimeout = builder.visibilityTimeout;
    }

    /** Starts a source for the queue at this URL, giving each {@link Message} as it is. */
    public static Builder<Message> builder(SqsClient client, String queueUrl) {
        return new Builder<>(client, queueUrl, message -> message);
    }

    /** The queue's URL. */
    public String queueUrl() {
        return queueUrl;
    }

    /** {@code SQS queue <its URL>}. */
    @Override
    public String description() {
        return "SQS queue " + queueUrl;
    }

    @Override
    public List<String> partitions() {
        return IntStream.range(0, lanes).mapToObj(String::valueOf).toList();
    }

    /**
     * Receives up to {@code max} messages, ten per call: the first call long-polls, the rest
     * don't wait and stop once SQS gives fewer than asked for, so a backlog drains a page at a time
     * rather than ten messages per poll interval.
     */
    @Override
    public List<Delivery<E, String>> receive(String lane, int max) {
        int limit = Math.max(1, max);
        List<Delivery<E, String>> received = new ArrayList<>();
        boolean first = true;
        int fetched = 0;
        while (fetched < limit) {
            int want = Math.min(MAX_BATCH, limit - fetched);
            ReceiveMessageRequest.Builder request = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(want)
                .waitTimeSeconds(first ? (int) waitTime.toSeconds() : 0)
                .messageAttributeNames("All")
                .messageSystemAttributeNames(MessageSystemAttributeName.ALL);
            if (visibilityTimeout != null) {
                request.visibilityTimeout((int) visibilityTimeout.toSeconds());
            }
            first = false;
            List<Message> messages = client.receiveMessage(request.build()).messages();
            fetched += messages.size();
            for (Message message : messages) {
                E entry;
                try {
                    entry = Objects.requireNonNull(decode.apply(message), "decoded message");
                } catch (RuntimeException e) {
                    LOGGER.error("Can't decode message {} of SQS queue {}; leaving it hidden for the redrive policy",
                        message.messageId(), queueUrl, e);
                    continue;
                }
                received.add(Delivery.of(entry, message.receiptHandle()));
            }
            if (messages.size() < want) {
                break;
            }
        }
        return received;
    }

    /**
     * Leaves the messages hidden until their visibility timeout runs out, so the queue's redrive
     * policy counts the receive and dead-letters a message that keeps failing.
     */
    @Override
    public void reject(String lane, List<String> receipts) {
        // Nothing to do: making them visible at once would only hand them straight back.
    }

    /**
     * Deletes the messages, ten at a time.
     *
     * @throws IllegalStateException naming the messages SQS didn't delete
     */
    @Override
    public void ack(String lane, List<String> receipts) {
        List<String> failed = new ArrayList<>();
        for (List<String> batch : batches(receipts)) {
            List<DeleteMessageBatchRequestEntry> entries = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                entries.add(DeleteMessageBatchRequestEntry.builder().id(String.valueOf(i)).receiptHandle(batch.get(i)).build());
            }
            client.deleteMessageBatch(request -> request.queueUrl(queueUrl).entries(entries)).failed().stream()
                .map(SqsSource::describe).forEach(failed::add);
        }
        if (!failed.isEmpty()) {
            throw new IllegalStateException("SQS didn't delete " + failed.size() + " message(s) of " + queueUrl + ": " + failed);
        }
    }

    /** Makes the messages visible again at once, ten at a time. */
    @Override
    public void nack(String lane, List<String> receipts) {
        List<String> failed = new ArrayList<>();
        for (List<String> batch : batches(receipts)) {
            List<ChangeMessageVisibilityBatchRequestEntry> entries = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                entries.add(ChangeMessageVisibilityBatchRequestEntry.builder().id(String.valueOf(i)).receiptHandle(batch.get(i)).visibilityTimeout(0).build());
            }
            client.changeMessageVisibilityBatch(request -> request.queueUrl(queueUrl).entries(entries)).failed().stream()
                .map(SqsSource::describe).forEach(failed::add);
        }
        if (!failed.isEmpty()) {
            throw new IllegalStateException("SQS didn't make " + failed.size() + " message(s) of " + queueUrl + " visible again: " + failed);
        }
    }

    private static List<List<String>> batches(List<String> receipts) {
        List<List<String>> batches = new ArrayList<>();
        for (int from = 0; from < receipts.size(); from += MAX_BATCH) {
            batches.add(receipts.subList(from, Math.min(receipts.size(), from + MAX_BATCH)));
        }
        return batches;
    }

    private static String describe(BatchResultErrorEntry error) {
        return error.code() + ": " + error.message();
    }

    @Override
    public String toString() {
        return "SqsSource[" + queueUrl + ", " + lanes + " lane(s)]";
    }

    /**
     * Sets up an {@link SqsSource}.
     *
     * @param <E> what a message becomes
     */
    public static final class Builder<E> {

        private final SqsClient client;
        private final String queueUrl;
        private final Function<Message, E> decode;
        private int lanes = 1;
        private Duration waitTime = Duration.ofSeconds(10);
        private @Nullable Duration visibilityTimeout;

        private Builder(SqsClient client, String queueUrl, Function<Message, E> decode) {
            this.client = Objects.requireNonNull(client, "client");
            this.queueUrl = Objects.requireNonNull(queueUrl, "queueUrl");
            this.decode = Objects.requireNonNull(decode, "decode");
        }

        /** What each message becomes: its body parsed, say. A message that can't be decoded is left hidden for the redrive policy. */
        public <T> Builder<T> decode(Function<Message, T> decode) {
            Builder<T> decoding = new Builder<>(client, queueUrl, decode);
            decoding.lanes = lanes;
            decoding.waitTime = waitTime;
            decoding.visibilityTimeout = visibilityTimeout;
            return decoding;
        }

        /** How many receivers read the queue at once across the cluster: one per lane. One unless set. */
        public Builder<E> lanes(int lanes) {
            if (lanes < 1) {
                throw new IllegalArgumentException("A queue is read on at least one lane, not " + lanes);
            }
            this.lanes = lanes;
            return this;
        }

        /** How long a receive waits for a message (SQS long polling): 0 to 20 seconds, 10 unless set. */
        public Builder<E> waitTime(Duration waitTime) {
            Objects.requireNonNull(waitTime, "waitTime");
            if (waitTime.isNegative() || waitTime.compareTo(Duration.ofSeconds(20)) > 0) {
                throw new IllegalArgumentException("SQS waits 0 to 20 seconds, not " + waitTime);
            }
            this.waitTime = waitTime;
            return this;
        }

        /** How long a received message stays hidden, in whole seconds, instead of the queue's own visibility timeout. */
        public Builder<E> visibilityTimeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.toSeconds() < 1 || timeout.compareTo(Duration.ofHours(12)) > 0) {
                throw new IllegalArgumentException("SQS hides a message for 1 second to 12 hours, not " + timeout);
            }
            this.visibilityTimeout = timeout;
            return this;
        }

        /** The source. */
        public SqsSource<E> build() {
            return new SqsSource<>(this);
        }
    }
}
