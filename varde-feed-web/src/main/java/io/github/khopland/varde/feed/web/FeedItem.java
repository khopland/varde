package io.github.khopland.varde.feed.web;

import java.time.Instant;
import java.util.Objects;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * An entry of an Atom, RSS or JSON Feed document. Its time places it in the feed. An entry that is updated gets a later
 * time, and is read again.
 *
 * @param id        unique in its feed: Atom's {@code id}, RSS's {@code guid} (or its {@code link}), JSON Feed's {@code id}
 * @param time      when it was last updated, or published if the feed says nothing of updates: Atom's {@code updated}, RSS's
 *                  {@code pubDate} (or Dublin Core's {@code date}), JSON Feed's {@code date_modified} or
 *                  {@code date_published}. Items are read in order of it
 * @param published when it was first published, if the feed says
 * @param title     its title, as text
 * @param link      the page it links to, resolved against the feed's address
 * @param summary   Atom's {@code summary}, RSS's {@code description}, JSON Feed's {@code summary}
 * @param content   Atom's {@code content}, RSS's {@code content:encoded}, JSON Feed's {@code content_html} or
 *                  {@code content_text}
 * @param raw       the entry as the document wrote it: an Atom {@code entry} or RSS {@code item} element as XML, with the
 *                  namespaces it uses declared, or a JSON Feed item as JSON. Read extensions from here
 */
@Experimental
public record FeedItem(String id, Instant time, @Nullable Instant published, @Nullable String title, @Nullable String link,
                       @Nullable String summary, @Nullable String content, String raw) {

    public FeedItem {
        Objects.requireNonNull(time, "time");
        Objects.requireNonNull(raw, "raw");
        if (id.isEmpty()) {
            throw new IllegalArgumentException("An item's id can't be empty");
        }
    }

    /** Where a read stops after this item: its time and id. */
    public ItemCursor cursor() {
        return new ItemCursor(time, id);
    }

    @Override
    public String toString() {
        return "FeedItem[" + id + " at " + time + (title == null ? "" : ", " + title) + "]";
    }

    public FeedItem published(@Nullable Instant published) {
        return new FeedItem(id, time, published, title, link, summary, content, raw);
    }

    public FeedItem title(@Nullable String title) {
        return new FeedItem(id, time, published, title, link, summary, content, raw);
    }

    public FeedItem link(@Nullable String link) {
        return new FeedItem(id, time, published, title, link, summary, content, raw);
    }

    public FeedItem summary(@Nullable String summary) {
        return new FeedItem(id, time, published, title, link, summary, content, raw);
    }

    public FeedItem content(@Nullable String content) {
        return new FeedItem(id, time, published, title, link, summary, content, raw);
    }
}
