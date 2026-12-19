package io.github.khopland.varde.feed;

/**
 * What an acknowledged feed ({@link io.github.khopland.varde.feed.source.AckSource}) does with a
 * delivery it can't take: one its source can't decode, or whose filter or route throws.
 *
 * <p>Set via {@link FeedOptions.Builder#poisonPolicy(PoisonPolicy)}. Cursor feeds always halt, since an ordered
 * log can't skip an entry; an operator moves past one with {@link VardeFeeds#seek}.
 */
public enum PoisonPolicy {

    /**
     * The default. Deliveries before the failing one are committed and acknowledged; the failing
     * one and the rest of the batch go back to the broker, and the lane retries with backoff. The
     * partition is marked failing ({@link PartitionStatus#failing()}, the {@code varde.feed.failing}
     * gauge, and the feed health indicator) until a poll succeeds, typically once a fixed decoder
     * is deployed. {@link VardeFeeds#skipFailing(String)} rejects one failing delivery to move on.
     * Nothing is lost, but on a queue that redelivers in order (RabbitMQ) the lane makes no
     * progress until the failure is fixed or skipped.
     */
    HALT,

    /**
     * The failing delivery is {@linkplain io.github.khopland.varde.feed.source.AckSource#reject
     * rejected} and the rest of the batch goes on. Use it only when the broker keeps rejected
     * messages: a RabbitMQ queue with a dead-letter exchange, or an SQS queue with a redrive
     * policy, read by a source told to leave rejected messages to it; otherwise they are gone. Rejections are counted in
     * {@link PartitionStatus#itemsRejected()}.
     */
    DEAD_LETTER
}
