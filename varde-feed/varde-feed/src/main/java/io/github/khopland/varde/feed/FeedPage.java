package io.github.khopland.varde.feed;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * The part of a {@link PublishedFeed} that one document shows.
 *
 * @param feed    name of the published feed
 * @param events  newest first
 * @param address the address the document was requested at
 * @param older   address of the document with the events before these, or null if there are none
 * @param updated when the newest event here was published, or the feed created if it has none
 * @param <E>     event type
 */
public record FeedPage<E>(String feed, List<FeedEvent<E>> events, URI address, @Nullable URI older, Instant updated) {

    public FeedPage {
        Objects.requireNonNull(feed, "feed");
        events = List.copyOf(events);
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(updated, "updated");
    }
}
