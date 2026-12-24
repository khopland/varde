package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * What a feed does with an entry it can't take: one its {@link io.github.khopland.varde.feed.source.AckSource source} can't
 * decode, or whose filter or handler throws. Set it with {@link FeedOptions.Builder#poisonPolicy}.
 */
@Experimental
public enum PoisonPolicy {

    /**
     * The default. What came before the failing entry is committed; the entry and what is after it are read again with
     * backoff, or go back to the broker. The partition is marked failing ({@link PartitionStatus#failing()}, the {@code
     * varde.feed.failing} gauge, and the feed health indicator) until a poll succeeds, typically once a fix is deployed.
     * {@link FeedClient#skipFailing()} rejects one failing entry to move on.
     */
    HALT,

    /**
     * The failing entry is given to {@link FeedHandler#onDeadLetter} and passed by. A queue's delivery is also {@linkplain
     * io.github.khopland.varde.feed.source.AckSource#reject rejected}: use this only when the broker keeps those, as a
     * RabbitMQ queue with a dead-letter exchange does, or an SQS queue with a redrive policy, read by a source told to
     * leave rejected messages to it. Counted in {@link PartitionStatus#itemsRejected()}.
     */
    DEAD_LETTER
}
