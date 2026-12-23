package io.github.khopland.varde.feed;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * An event of a {@link PublishedFeed}, as a {@link FeedSink} or {@link FeedFormat} gets it.
 *
 * @param feed        name of the published feed
 * @param position    place in the feed, from 1, in the order events were committed
 * @param id          stays the same when the event is delivered again, so consumers can drop repeats
 * @param key         what the event is about, such as an order id, or null
 * @param value       the event
 * @param contentType short content-type tag of {@code encoded}, such as {@code json}
 * @param encoded     the event as the engine's payload codec stored it
 * @param appendedAt  when the application appended it
 * @param publishedAt when it became readable; grows with {@code position}, and no two events share one
 * @param <E>         event type
 */
@Experimental
@SuppressWarnings("ArrayRecordComponent")
public record FeedEvent<E>(
    String feed,
    long position,
    UUID id,
    @Nullable String key,
    E value,
    String contentType,
    byte[] encoded,
    Instant appendedAt,
    Instant publishedAt
) {
    public FeedEvent {
        Objects.requireNonNull(feed, "feed");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(contentType, "contentType");
        Objects.requireNonNull(encoded, "encoded");
        Objects.requireNonNull(appendedAt, "appendedAt");
        Objects.requireNonNull(publishedAt, "publishedAt");
    }
}
