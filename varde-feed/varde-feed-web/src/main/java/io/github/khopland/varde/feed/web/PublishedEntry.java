package io.github.khopland.varde.feed.web;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

/**
 * One event received from a {@link SequenceJsonFormat} HTTP endpoint via {@link PublishedFeedSource}.
 *
 * @param position    monotonic sequence number assigned by the publisher
 * @param id          unique event id
 * @param key         optional entity/partition key
 * @param payload     deserialized event payload
 * @param appendedAt  when the publisher's transaction appended the event
 * @param publishedAt when the publisher numbered the event
 * @param <E>         payload type
 */
public record PublishedEntry<E>(
    long position,
    UUID id,
    @Nullable String key,
    E payload,
    Instant appendedAt,
    Instant publishedAt
) {
    public PublishedEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(appendedAt, "appendedAt");
        Objects.requireNonNull(publishedAt, "publishedAt");
    }
}
