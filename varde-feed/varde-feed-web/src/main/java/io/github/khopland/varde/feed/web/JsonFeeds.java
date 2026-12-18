package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** JSON Feed documents, versions 1 and 1.1. */
final class JsonFeeds {

    private JsonFeeds() {
    }

    static FeedDocument parse(byte[] body, URI address) {
        JsonNode feed = JsonMapper.shared().readTree(body);
        JsonNode itemsNode = feed.get("items");
        if (!feed.isObject() || itemsNode == null || !itemsNode.isArray()) {
            throw new IllegalStateException(address + " isn't a JSON Feed document: it has no items");
        }
        List<FeedItem> items = new ArrayList<>();
        List<String> undated = new ArrayList<>();
        for (JsonNode item : itemsNode.values()) {
            if (!item.isObject()) {
                continue;
            }
            String link = FeedDocument.resolve(address, text(item, "url"));
            String title = text(item, "title");
            String summary = text(item, "summary");
            String html = text(item, "content_html");
            String content = html != null ? html : text(item, "content_text");
            String id = text(item, "id");
            if (id == null) {
                id = link != null ? link : FeedDocument.hashId(title, summary, content);
            }
            Instant published = FeedDates.parse(text(item, "date_published"));
            Instant modified = FeedDates.parse(text(item, "date_modified"));
            Instant time = modified != null ? modified : published;
            if (time == null) {
                undated.add(id);
                continue;
            }
            items.add(FeedItem.builder(id, time).published(published).title(title).link(link).summary(summary).content(content)
                .raw(item.toString()).build());
        }
        return new FeedDocument(items, undated, address, FeedDocument.older(address, text(feed, "next_url")));
    }

    /** A string member, or a number written as one (some feeds number their ids). */
    private static @Nullable String text(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !(value.isString() || value.isNumber())) {
            return null;
        }
        return FeedDocument.blankToNull(value.asString());
    }
}
