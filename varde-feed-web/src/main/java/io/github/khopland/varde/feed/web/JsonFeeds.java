package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.time.Instant;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** JSON Feed documents, versions 1 and 1.1. */
final class JsonFeeds {

    private JsonFeeds() {}

    static FeedDocument parse(byte[] body, URI address) {
        JsonNode feed = JsonMapper.shared().readTree(body);
        JsonNode items = feed.get("items");
        if (items == null || !items.isArray()) {
            throw new IllegalStateException(Http.safe(address) + " isn't a JSON Feed document: it has no items");
        }
        FeedDocument.Items out = new FeedDocument.Items(address, null);
        for (JsonNode item : items.values()) {
            if (item.isObject()) {
                Instant published = FeedDates.parse(text(item, "date_published"));
                Instant modified = FeedDates.parse(text(item, "date_modified"));
                String html = text(item, "content_html");
                out.add(text(item, "id"), modified != null ? modified : published, published, text(item, "title"), text(item, "url"),
                    text(item, "summary"), html != null ? html : text(item, "content_text"), item.toString());
            }
        }
        return out.document(null, Http.resolve(address, text(feed, "next_url")), null);
    }

    /** A string member, or a number written as one (some feeds number their ids). */
    private static @Nullable String text(JsonNode node, String name) {
        JsonNode value = node.get(name);
        return value == null || !(value.isString() || value.isNumber()) ? null : FeedDocument.blankToNull(value.asString());
    }
}
