package io.github.khopland.varde.feed.web;

import java.util.Objects;
import java.util.function.BiConsumer;

import io.github.khopland.varde.feed.FeedEvent;

/** The items that {@link AtomFormat} and {@link JsonFeedFormat} write for events. */
final class Items {

    private Items() {
    }

    static <E> FeedItem of(FeedEvent<E> event, BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper) {
        String id = "urn:uuid:" + event.id();
        FeedItem.Builder item = FeedItem.builder(id, event.publishedAt())
            .published(event.publishedAt())
            .title(Objects.requireNonNullElse(event.key(), id));
        mapper.accept(event, item);
        return item.build();
    }
}
