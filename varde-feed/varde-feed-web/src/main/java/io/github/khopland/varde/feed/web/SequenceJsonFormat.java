package io.github.khopland.varde.feed.web;

import java.util.Objects;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Serves a {@link io.github.khopland.varde.feed.PublishedFeed} as a sequence-paged JSON document
 * supporting {@code ?after=<seq>&limit=<n>} (forward), {@code ?before=<seq>&limit=<n>} (backward),
 * {@code ?limit=0} (bounds/lag), and {@code ?at=<iso-instant>} (time seek).
 *
 * <p>Pair with {@link PublishedFeedSource} on the consumer side for full-capability HTTP feed
 * replication ({@link io.github.khopland.varde.feed.source.ReverseCursorSource},
 * {@link io.github.khopland.varde.feed.source.Bounded},
 * {@link io.github.khopland.varde.feed.source.TimeSeekable}, and
 * {@link io.github.khopland.varde.feed.source.Lag}).
 *
 * @param <E> event payload type
 */
public final class SequenceJsonFormat<E> implements FeedFormat<E> {

    private final JsonMapper mapper;

    private SequenceJsonFormat(JsonMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    /** Format using Jackson's shared {@link JsonMapper}. */
    public static <E> SequenceJsonFormat<E> of() {
        return new SequenceJsonFormat<>(JsonMapper.shared());
    }

    /** Format using a custom {@link JsonMapper} to serialize event payloads. */
    public static <E> SequenceJsonFormat<E> of(JsonMapper mapper) {
        return new SequenceJsonFormat<>(mapper);
    }

    @Override
    public String contentType() {
        return "application/json;charset=UTF-8";
    }

    @Override
    public byte[] render(FeedPage<E> page) {
        ObjectNode root = mapper.createObjectNode();
        root.put("feed", page.feed());
        root.put("trimmed", page.trimmed());
        root.put("last", page.last());
        root.put("more", page.more());
        if (page.atPosition() != null) {
            root.put("atPosition", page.atPosition());
        }
        ArrayNode events = root.putArray("events");
        for (FeedEvent<E> event : page.events()) {
            ObjectNode item = events.addObject();
            item.put("position", event.position());
            item.put("id", event.id().toString());
            if (event.key() != null) {
                item.put("key", event.key());
            }
            item.put("appendedAt", event.appendedAt().toString());
            item.put("publishedAt", event.publishedAt().toString());
            item.set("payload", mapper.valueToTree(event.value()));
        }
        return mapper.writeValueAsBytes(root);
    }
}
