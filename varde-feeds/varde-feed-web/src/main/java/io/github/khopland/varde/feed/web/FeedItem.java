package io.github.khopland.varde.feed.web;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * An entry of an Atom, RSS or JSON Feed document: its id and time, the fields every format has,
 * and the entry as the document wrote it, to read anything else from.
 *
 * <p>Its {@linkplain #time() time} places it in the feed: the time it was last updated, or
 * published if the feed says nothing of updates. An entry that is updated gets a later time, and
 * is read again.
 */
public final class FeedItem {

    private final String id;
    private final Instant time;
    private final @Nullable Instant published;
    private final @Nullable String title;
    private final @Nullable String link;
    private final @Nullable String summary;
    private final @Nullable String content;
    private final String raw;

    private FeedItem(Builder builder) {
        this.id = builder.id;
        this.time = builder.time;
        this.published = builder.published;
        this.title = builder.title;
        this.link = builder.link;
        this.summary = builder.summary;
        this.content = builder.content;
        this.raw = builder.raw;
    }

    /**
     * Starts an item, as a test of a feed's routing may need one.
     *
     * @param id   unique in its feed: Atom's {@code id}, RSS's {@code guid}, JSON Feed's {@code id}
     * @param time when it was last updated, or published
     */
    public static Builder builder(String id, Instant time) {
        return new Builder(id, time);
    }

    /** Unique in its feed: Atom's {@code id}, RSS's {@code guid} (or its {@code link}), JSON Feed's {@code id}. */
    public String id() {
        return id;
    }

    /**
     * When it was last updated, or published if the feed says nothing of updates: Atom's
     * {@code updated}, RSS's {@code pubDate} (or Dublin Core's {@code date}), JSON Feed's
     * {@code date_modified} or {@code date_published}. Items are read in order of it.
     */
    public Instant time() {
        return time;
    }

    /** When it was first published, if the feed says: Atom's {@code published}, RSS's {@code pubDate}, JSON Feed's {@code date_published}. */
    public @Nullable Instant published() {
        return published;
    }

    /** Its title, as text. */
    public @Nullable String title() {
        return title;
    }

    /** The page it links to, resolved against the feed's address. */
    public @Nullable String link() {
        return link;
    }

    /** Its summary: Atom's {@code summary}, RSS's {@code description}, JSON Feed's {@code summary}. */
    public @Nullable String summary() {
        return summary;
    }

    /** Its content: Atom's {@code content}, RSS's {@code content:encoded}, JSON Feed's {@code content_html} or {@code content_text}. */
    public @Nullable String content() {
        return content;
    }

    /**
     * The entry as the document wrote it: an Atom {@code entry} or RSS {@code item} element as XML,
     * with the namespaces it uses declared, or a JSON Feed item as JSON. Read extensions from here.
     */
    public String raw() {
        return raw;
    }

    /** Where a read stops after this item: its time and id. */
    public ItemCursor cursor() {
        return ItemCursor.of(time, id);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof FeedItem that && id.equals(that.id) && time.equals(that.time) && Objects.equals(published, that.published)
            && Objects.equals(title, that.title) && Objects.equals(link, that.link) && Objects.equals(summary, that.summary)
            && Objects.equals(content, that.content) && raw.equals(that.raw);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, time);
    }

    @Override
    public String toString() {
        return "FeedItem[" + id + " at " + time + (title == null ? "" : ", " + title) + "]";
    }

    /** Sets up a {@link FeedItem}. */
    public static final class Builder {

        private final String id;
        private final Instant time;
        private @Nullable Instant published;
        private @Nullable String title;
        private @Nullable String link;
        private @Nullable String summary;
        private @Nullable String content;
        private String raw = "";

        private Builder(String id, Instant time) {
            this.id = Objects.requireNonNull(id, "id");
            this.time = Objects.requireNonNull(time, "time");
            if (id.isEmpty()) {
                throw new IllegalArgumentException("An item's id can't be empty");
            }
        }

        /** When it was first published. */
        public Builder published(@Nullable Instant published) {
            this.published = published;
            return this;
        }

        /** Its title. */
        public Builder title(@Nullable String title) {
            this.title = title;
            return this;
        }

        /** The page it links to. */
        public Builder link(@Nullable String link) {
            this.link = link;
            return this;
        }

        /** Its summary. */
        public Builder summary(@Nullable String summary) {
            this.summary = summary;
            return this;
        }

        /** Its content. */
        public Builder content(@Nullable String content) {
            this.content = content;
            return this;
        }

        /** The entry as the document wrote it. Empty unless set. */
        public Builder raw(String raw) {
            this.raw = Objects.requireNonNull(raw, "raw");
            return this;
        }

        /** The item. */
        public FeedItem build() {
            return new FeedItem(this);
        }
    }
}
