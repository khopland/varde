package io.github.khopland.varde.feed.web;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

import tools.jackson.databind.json.JsonMapper;

/**
 * Serves a published feed as JSON Feed 1.1, with links to older items:
 *
 * <pre>{@code
 * JsonFeedFormat.of("Orders", (event, item) -> item
 *     .title("Order " + event.key() + " was paid")
 *     .link("https://shop.example.com/orders/" + event.key()))
 * }</pre>
 *
 * <p>The mapper gets each event with an item that has its id and time, and its key (or else its id) as
 * the title, and returns the item to write. Content is written as text; see {@link #withHtmlContent}.
 *
 * @param <E> event type
 */
@Experimental
public record JsonFeedFormat<E>(
    String title,
    BiFunction<? super FeedEvent<E>, ? super FeedItem, FeedItem> mapper,
    boolean htmlContent
) implements FeedFormat<E> {

    public JsonFeedFormat {
        Objects.requireNonNull(title, "title");
        Objects.requireNonNull(mapper, "mapper");
    }

    /** A feed called {@code title}. */
    public static <E> JsonFeedFormat<E> of(String title, BiFunction<? super FeedEvent<E>, ? super FeedItem, FeedItem> mapper) {
        return new JsonFeedFormat<>(title, mapper, false);
    }

    /** Marks items' content as HTML. The mapper must escape what it puts there from events. */
    public JsonFeedFormat<E> withHtmlContent() {
        return new JsonFeedFormat<>(title, mapper, true);
    }

    @Override
    public String contentType() {
        return "application/feed+json;charset=UTF-8";
    }

    @Override
    public byte[] render(FeedPage<E> page) {
        Map<String, Object> feed = new LinkedHashMap<>();
        put(feed, "version", "https://jsonfeed.org/version/1.1");
        put(feed, "title", title);
        put(feed, "feed_url", page.address());
        put(feed, "next_url", page.older());
        put(feed, "items", page.events().stream().map(event -> json(AtomFormat.item(event, mapper))).toList());
        return JsonMapper.shared().writeValueAsBytes(feed);
    }

    private Map<String, Object> json(FeedItem item) {
        String itemTitle = Objects.requireNonNullElse(item.title(), item.id());
        Map<String, Object> json = new LinkedHashMap<>();
        put(json, "id", item.id());
        put(json, "title", itemTitle);
        put(json, "url", item.link());
        put(json, "summary", item.summary());
        put(json, htmlContent && item.content() != null ? "content_html" : "content_text", // an item needs content
            item.content() != null ? item.content() : Objects.requireNonNullElse(item.summary(), itemTitle));
        put(json, "date_published", item.published());
        put(json, "date_modified", item.time());
        return json;
    }

    private static void put(Map<String, Object> json, String name, @Nullable Object value) {
        if (value != null) {
            json.put(name, value instanceof List<?> ? value : value.toString());
        }
    }
}
