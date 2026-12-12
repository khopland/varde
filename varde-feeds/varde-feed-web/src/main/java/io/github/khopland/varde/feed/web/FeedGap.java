package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * What a {@link WebFeedSource} found when the feed no longer reached back to the last item read:
 * more items were added since it was last read than the feed keeps, or than {@linkplain
 * WebFeedSource.Builder#maxPages the pages walked} hold, so items between the two may never be
 * read. Reading goes on from the oldest item there is, unless the gap handler throws.
 */
public final class FeedGap {

    private final String partition;
    private final URI feed;
    private final ItemCursor cursor;
    private final ItemCursor oldest;
    private final int pages;
    private final boolean morePages;

    FeedGap(String partition, URI feed, ItemCursor cursor, ItemCursor oldest, int pages, boolean morePages) {
        this.partition = Objects.requireNonNull(partition, "partition");
        this.feed = Objects.requireNonNull(feed, "feed");
        this.cursor = Objects.requireNonNull(cursor, "cursor");
        this.oldest = Objects.requireNonNull(oldest, "oldest");
        this.pages = pages;
        this.morePages = morePages;
    }

    /** The partition read. */
    public String partition() {
        return partition;
    }

    /** The feed's address. */
    public URI feed() {
        return feed;
    }

    /** Where the partition was read from: after the last item read before. */
    public ItemCursor cursor() {
        return cursor;
    }

    /** The oldest item the feed has now after the cursor: items between the cursor and it may be lost. */
    public ItemCursor oldest() {
        return oldest;
    }

    /** How many documents were read, the newest and those it links back to. */
    public int pages() {
        return pages;
    }

    /** Whether the feed links back to more documents than were read: a higher {@code maxPages} may close the gap. */
    public boolean morePages() {
        return morePages;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof FeedGap that && partition.equals(that.partition) && feed.equals(that.feed) && cursor.equals(that.cursor)
            && oldest.equals(that.oldest) && pages == that.pages && morePages == that.morePages;
    }

    @Override
    public int hashCode() {
        return Objects.hash(partition, feed, cursor, oldest);
    }

    @Override
    public String toString() {
        return "Feed " + feed + " (partition " + partition + ") no longer reaches back to " + cursor + ": the oldest item after it in "
            + pages + " document(s) is " + oldest + (morePages ? ", and it links back to more documents than were read" : "")
            + "; items between them may be lost";
    }
}
