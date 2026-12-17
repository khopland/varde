package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.time.Instant;
import java.util.Objects;
import java.util.function.BiConsumer;

import io.github.khopland.varde.feed.FeedEvent;
import io.github.khopland.varde.feed.FeedFormat;
import io.github.khopland.varde.feed.FeedPage;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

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
 * the title. Content is written as text; see {@link #withHtmlContent}.
 *
 * @param <E> event type
 */
public final class JsonFeedFormat<E> implements FeedFormat<E> {

    private final String title;
    private final BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper;
    private final boolean htmlContent;

    private JsonFeedFormat(
        String title,
        BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper,
        boolean htmlContent
    ) {
        this.title = Objects.requireNonNull(title, "title");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.htmlContent = htmlContent;
    }

    /** A feed called {@code title}. */
    public static <E> JsonFeedFormat<E> of(
        String title,
        BiConsumer<? super FeedEvent<E>, ? super FeedItem.Builder> mapper
    ) {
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
        JsonMapper json = JsonMapper.shared();
        ObjectNode feed = json.createObjectNode();
        feed.put("version", "https://jsonfeed.org/version/1.1");
        feed.put("title", title);
        feed.put("feed_url", page.address().toString());
        URI older = page.older();
        if (older != null) {
            feed.put("next_url", older.toString());
        }
        ArrayNode items = feed.putArray("items");
        for (FeedEvent<E> event : page.events()) {
            write(items.addObject(), Items.of(event, mapper));
        }
        return json.writeValueAsBytes(feed);
    }

    private void write(ObjectNode json, FeedItem item) {
        String itemTitle = Objects.requireNonNullElse(item.title(), item.id());
        json.put("id", item.id());
        json.put("title", itemTitle);
        if (item.link() != null) {
            json.put("url", item.link());
        }
        if (item.summary() != null) {
            json.put("summary", item.summary());
        }
        String content = item.content();
        if (content != null) {
            json.put(htmlContent ? "content_html" : "content_text", content);
        } else {
            json.put("content_text", Objects.requireNonNullElse(item.summary(), itemTitle)); // an item needs content
        }
        Instant published = item.published();
        if (published != null) {
            json.put("date_published", published.toString());
        }
        json.put("date_modified", item.time().toString());
    }
}
