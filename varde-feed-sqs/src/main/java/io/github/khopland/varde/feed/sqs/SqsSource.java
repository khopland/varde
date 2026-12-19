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
 * <p>A message that can't be decoded comes back as {@link Delivery#undecodable}, and the feed's
 * {@link io.github.khopland.varde.feed.PoisonPolicy} decides. A halted message is made visible
 * again at once. A rejected one ({@code DEAD_LETTER}, or a skip) is deleted, as SQS has no way to send a
 * single message to the dead-letter queue. To have the queue's redrive policy do it instead, set
 * {@link Builder#leaveRejectedToRedrive}.
 *
 * @param <E> what a message becomes
 */
public final class SqsSource<E> implements AckSource<E, String> {

    /** The most messages SQS gives in one receive, and takes in one batch. */
    public static final int MAX_BATCH = 10;

    private final SqsClient client;
    private final String queueUrl;
    private final Function<Message, E> decode;
    private final int lanes;
    private final Duration waitTime;
    private final @Nullable Duration visibilityTimeout;
    private final boolean leaveRejectedToRedrive;

    private SqsSource(Builder<E> builder) {
        this.client = builder.client;
        this.queueUrl = builder.queueUrl;
        this.decode = builder.decode;
        this.lanes = builder.lanes;
        this.waitTime = builder.waitTime;
        this.visibilityTimeout = builder.visibilityTimeout;
        this.leaveRejectedToRedrive = builder.leaveRejectedToRedrive;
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
     * rather than ten messages per poll interval. If a call fails, what the ones before it gave is made
     * visible again at once, and the receive fails.
     */
    @Override
    public List<Delivery<E, String>> receive(String lane, int max) {
        int limit = Math.max(1, max);
        List<Message> received = new ArrayList<>();
        try {
            while (received.size() < limit) {
                int want = Math.min(MAX_BATCH, limit - received.size());
                ReceiveMessageRequest.Builder request = ReceiveMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .maxNumberOfMessages(want)
                    .waitTimeSeconds(received.isEmpty() ? (int) waitTime.toSeconds() : 0)
                    .messageAttributeNames("All")
                    .messageSystemAttributeNames(MessageSystemAttributeName.ALL);
                if (visibilityTimeout != null) {
                    request.visibilityTimeout((int) visibilityTimeout.toSeconds());
                }
                List<Message> messages = client.receiveMessage(request.build()).messages();
                received.addAll(messages);
                if (messages.size() < want) {
                    break;
                }
            }
            List<Delivery<E, String>> deliveries = new ArrayList<>();
            for (Message message : received) {
                deliveries.add(decoded(message));
            }
            return deliveries;
        } catch (Throwable t) {
            try {
                nack(lane, received.stream().map(Message::receiptHandle).toList());
            } catch (RuntimeException e) {
                t.addSuppressed(e);
            }
            throw t;
        }
    }

    private Delivery<E, String> decoded(Message message) {
        try {
            return Delivery.of(Objects.requireNonNull(decode.apply(message), "decoded message"), message.receiptHandle());
        } catch (RuntimeException e) {
            return Delivery.undecodable(message.receiptHandle(), e);
        }
    }

    /**
     * Deletes the messages, or leaves them hidden until their visibility timeout runs out if they are
     * {@linkplain Builder#leaveRejectedToRedrive left to the queue's redrive policy}.
     *
     * @throws IllegalStateException naming the messages SQS didn't delete
     */
    @Override
    public void reject(String lane, List<String> receipts) {
        if (!leaveRejectedToRedrive) {
            ack(lane, receipts);
        }
    }

    /**
     * Deletes the messages, ten at a time. A batch that fails doesn't keep the others from being deleted.
     *
     * @throws IllegalStateException naming the messages SQS didn't delete
     */
    @Override
    public void ack(String lane, List<String> receipts) {
        eachBatch(receipts, "delete", "", batch -> {
            List<DeleteMessageBatchRequestEntry> entries = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                entries.add(DeleteMessageBatchRequestEntry.builder().id(String.valueOf(i)).receiptHandle(batch.get(i)).build());
            }
            return client.deleteMessageBatch(request -> request.queueUrl(queueUrl).entries(entries)).failed();
        });
    }

    /** Makes the messages visible again at once, ten at a time. A batch that fails doesn't keep the others from it. */
    @Override
    public void nack(String lane, List<String> receipts) {
        eachBatch(receipts, "make", " visible again", batch -> {
            List<ChangeMessageVisibilityBatchRequestEntry> entries = new ArrayList<>();
            for (int i = 0; i < batch.size(); i++) {
                entries.add(ChangeMessageVisibilityBatchRequestEntry.builder().id(String.valueOf(i)).receiptHandle(batch.get(i)).visibilityTimeout(0).build());
            }
            return client.changeMessageVisibilityBatch(request -> request.queueUrl(queueUrl).entries(entries)).failed();
        });
    }

    /** Sends every batch, then fails if SQS didn't do it for some of the messages. */
    private void eachBatch(List<String> receipts, String verb, String rest, Function<List<String>, List<BatchResultErrorEntry>> send) {
        int failed = 0;
        List<String> reasons = new ArrayList<>();
        List<RuntimeException> failures = new ArrayList<>();
        for (List<String> batch : batches(receipts)) {
            try {
                List<BatchResultErrorEntry> errors = send.apply(batch);
                failed += errors.size();
                errors.forEach(error -> reasons.add(describe(error)));
            } catch (RuntimeException e) {
                failed += batch.size();
                reasons.add(String.valueOf(e.getMessage()));
                failures.add(e);
            }
        }
        if (failed > 0) {
            IllegalStateException failure = new IllegalStateException(
                "SQS didn't " + verb + " " + failed + " message(s) of " + queueUrl + rest + ": " + reasons, failures.isEmpty() ? null : failures.getFirst());
            failures.stream().skip(1).forEach(failure::addSuppressed);
            throw failure;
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
        private boolean leaveRejectedToRedrive;

        private Builder(SqsClient client, String queueUrl, Function<Message, E> decode) {
            this.client = Objects.requireNonNull(client, "client");
            this.queueUrl = Objects.requireNonNull(queueUrl, "queueUrl");
            this.decode = Objects.requireNonNull(decode, "decode");
        }

        /** What each message becomes: its body parsed, say. A message that can't be decoded is handled by the feed's poison policy. */
        public <T> Builder<T> decode(Function<Message, T> decode) {
            Builder<T> decoding = new Builder<>(client, queueUrl, decode);
            decoding.lanes = lanes;
            decoding.waitTime = waitTime;
            decoding.visibilityTimeout = visibilityTimeout;
            decoding.leaveRejectedToRedrive = leaveRejectedToRedrive;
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

        /**
         * Leaves rejected messages hidden instead of deleting them. They come back after the visibility
         * timeout, and are rejected again, until the queue's redrive policy moves them to its dead-letter
         * queue after {@code maxReceiveCount} receives. Set it only on a queue with such a policy: on
         * any other a message that can't be taken keeps coming back, whatever the poison policy or an
         * operator's skip says.
         */
        public Builder<E> leaveRejectedToRedrive() {
            this.leaveRejectedToRedrive = true;
            return this;
        }

        /** The source. */
        public SqsSource<E> build() {
            return new SqsSource<>(this);
        }
    }
}
