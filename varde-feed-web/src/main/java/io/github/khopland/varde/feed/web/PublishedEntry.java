package io.github.khopland.varde.feed.web;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * An event read by a {@link PublishedFeedSource}, as {@link SequenceJsonFormat} wrote it.
 *
 * @param position    its place in the published feed
 * @param id          stays the same when the event is read again
 * @param key         what it is about, if the publisher said
 * @param payload     the event
 * @param appendedAt  when the publisher's transaction appended it
 * @param publishedAt when the publisher gave it its position
 */
@Experimental
public record PublishedEntry<E>(long position, UUID id, @Nullable String key, E payload, Instant appendedAt, Instant publishedAt) {

    public PublishedEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(payload, "payload");
    }
}
