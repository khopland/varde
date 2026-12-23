package io.github.khopland.varde.feed.web;

import java.util.List;

import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serves a {@link io.github.khopland.varde.feed.PublishedFeed} as JSON that a {@link PublishedFeedSource} reads with
 * everything the feed can do: {@code ?after=<position>&limit=<n>} forward, {@code ?before=<position>&limit=<n>} backward,
 * {@code ?limit=0} for how far it goes, and {@code ?at=<iso-instant>} for the position at a time.
 *
 * @param mapper writes the events
 */
@Experimental
public record SequenceJsonFormat<E>(JsonMapper mapper) implements FeedFormat<E> {

    record Document<E>(String feed, long trimmed, long last, boolean more, @Nullable Long atPosition, List<PublishedEntry<E>> events) {}

    /** Writes events with Jackson's shared mapper. */
    public static <E> SequenceJsonFormat<E> of() {
        return new SequenceJsonFormat<>(JsonMapper.shared());
    }

    @Override
    public String contentType() {
        return "application/json;charset=UTF-8";
    }

    @Override
    public byte[] render(FeedPage<E> page) {
        return mapper.writeValueAsBytes(new Document<>(page.feed(), page.trimmed(), page.last(), page.more(), page.atPosition(),
            page.events().stream().map(event -> new PublishedEntry<>(event.position(), event.id(), event.key(), event.value(),
                event.appendedAt(), event.publishedAt())).toList()));
    }
}
