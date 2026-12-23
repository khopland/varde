package io.github.khopland.varde.feed.web;

import java.net.URI;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * What a {@link WebFeedSource} found when the feed no longer reached back to the last item read:
 * more items were added since it was last read than the feed keeps, or than the {@code maxPages}
 * documents read hold, so items between the two may never be read. Reading goes on from the oldest
 * item there is, unless the gap handler throws.
 *
 * @param feed      the feed's address
 * @param cursor    the last item read before
 * @param oldest    the oldest item the feed has now after the cursor
 * @param pages     how many documents were read, the newest and those it links back to
 * @param morePages whether the feed links back to more documents than that: a higher {@code maxPages} may close the gap
 */
@Experimental
public record FeedGap(URI feed, ItemCursor cursor, ItemCursor oldest, int pages, boolean morePages) {

    @Override
    public String toString() {
        return "Feed " + Http.safe(feed) + " no longer reaches back to " + cursor + ": the oldest item after it in "
            + pages + " document(s) is " + oldest + (morePages ? ", and it links back to more documents than were read" : "")
            + "; items between them may be lost";
    }
}
