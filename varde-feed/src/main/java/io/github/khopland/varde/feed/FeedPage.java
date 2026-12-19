package io.github.khopland.varde.feed;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * The part of a {@link PublishedFeed} that one document shows.
 *
 * @param feed       name of the published feed
 * @param events     events on this page (newest first for {@code before} requests, oldest first for {@code after})
 * @param address    the address the document was requested at
 * @param older      address of the document with the events before these, or null if there are none
 * @param updated    when the newest event here was published, or the feed created if it has none
 * @param trimmed    highest position deleted by retention (0 while nothing has been deleted)
 * @param last       highest numbered position currently in the log
 * @param more       whether further events exist in the requested direction beyond this page
 * @param atPosition resolved sequence cursor when requested with {@code ?at=<instant>}, or null
 * @param <E>        event type
 */
public record FeedPage<E>(
    String feed,
    List<FeedEvent<E>> events,
    URI address,
    @Nullable URI older,
    Instant updated,
    long trimmed,
    long last,
    boolean more,
    @Nullable Long atPosition
) {

    public FeedPage(String feed, List<FeedEvent<E>> events, URI address, @Nullable URI older, Instant updated) {
        this(feed, events, address, older, updated, 0L, 0L, older != null, null);
    }

    public FeedPage {
        Objects.requireNonNull(feed, "feed");
        events = List.copyOf(events);
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(updated, "updated");
    }
}
