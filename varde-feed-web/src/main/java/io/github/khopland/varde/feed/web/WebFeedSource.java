package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An Atom, RSS or JSON Feed document read as a feed: its items, in order of their
 * {@linkplain FeedItem#time() time}, from the oldest not yet read.
 *
 * <p>A web feed shows only its newest items. Each read fetches the document, and if every item in
 * it is newer than the cursor, walks back through the documents it links to (RFC 5005's
 * {@code prev-archive} or {@code next} link, JSON Feed's {@code next_url}) until it reaches the
 * cursor or has read {@linkplain #maxPages the most documents it may}. If it can't reach
 * the cursor, more items were added since the last read than the feed keeps, and some may never be
 * read: that {@link FeedGap} goes to {@linkplain #onGap the gap handler}, which logs it
 * unless set otherwise, and reading goes on from the oldest item there is. Documents are
 * fetched with {@code If-None-Match} and {@code If-Modified-Since}, so a feed that hasn't changed
 * costs a {@code 304}.
 *
 * <p>Items are read in order of their time and then their id, and the cursor is the last item's
 * time and id. An item that is updated gets a later time, and is read again; give
 * its tasks a dedup key from {@link FeedItem#cursor()} rather than the id alone if updates are to
 * be handled. An item with an earlier time than one already read, as a back-dated item has, is
 * never read. Items with no date are left out, with a warning.
 *
 * <p>What a document links to is the feed's say, so links are followed only over HTTP and to the origin
 * of the feed or of the document itself, unless {@linkplain HttpOption#followOtherOrigins told otherwise}.
 */
@Experimental
public final class WebFeedSource implements CursorSource<FeedItem, ItemCursor>, Bounded<FeedItem, ItemCursor>,
    TimeSeekable<ItemCursor>, SeeksToLatest<ItemCursor> {

    private static final Logger log = LoggerFactory.getLogger(WebFeedSource.class);
    private static final String ACCEPT = "application/atom+xml, application/rss+xml, application/feed+json, application/json;q=0.9, "
        + "application/xml;q=0.8, text/xml;q=0.8, */*;q=0.5";

    private final URI feed;
    private final Http http;
    private final int maxPages;
    private final Consumer<FeedGap> onGap;

    private WebFeedSource(URI feed, Http http, int maxPages, Consumer<FeedGap> onGap) {
        this.feed = feed;
        this.http = http;
        this.maxPages = maxPages;
        this.onGap = onGap;
    }

    public static WebFeedSource of(String feed, HttpOption... http) {
        return new WebFeedSource(URI.create(feed), new Http(http), 10, gap -> log.warn("{}", gap));
    }

    /**
     * This source with another limit on how many documents a read may fetch, the newest and the older ones it links to,
     * before it gives up reaching the cursor. Also how far back a read from the beginning goes. Ten unless set.
     */
    public WebFeedSource maxPages(int pages) {
        if (pages < 1) {
            throw new IllegalArgumentException("maxPages must be >= 1, not " + pages);
        }
        return new WebFeedSource(feed, http, pages, onGap);
    }

    /**
     * This source calling {@code handler} when a read finds a {@link FeedGap}, rather than log a warning. If it throws,
     * the read fails, and is retried until an operator moves the cursor past the gap.
     */
    public WebFeedSource onGap(Consumer<FeedGap> handler) {
        return new WebFeedSource(feed, http, maxPages, Objects.requireNonNull(handler, "handler"));
    }

    @Override
    public String description() {
        return "Feed " + Http.safe(feed);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<ItemCursor> cursors() {
        return ItemCursor.CODEC;
    }

    @Override
    public ItemCursor beginning(String partition) {
        return ItemCursor.BEGINNING;
    }

    @Override
    public Page<FeedItem, ItemCursor> read(String partition, ItemCursor cursor, int max) throws Exception {
        Map<String, FeedItem> newest = new HashMap<>();
        Set<URI> visited = new HashSet<>();
        URI next = feed;
        boolean reached = false;
        while (next != null && !reached && visited.size() < maxPages && visited.add(next)) {
            FeedDocument document = http.document(feed, next, ACCEPT, FeedDocument::parse);
            List<FeedItem> items = dated(document);
            items.forEach(item -> newest.merge(item.id(), item, (a, b) -> a.time().isAfter(b.time()) ? a : b));
            reached = items.stream().anyMatch(item -> item.cursor().compareTo(cursor) <= 0);
            next = items.isEmpty() ? null : http.link(feed, document.address(), document.older());
        }
        List<FeedItem> fresh = newest.values().stream().filter(item -> item.cursor().compareTo(cursor) > 0)
            .sorted(Comparator.comparing(FeedItem::cursor)).toList();
        if (fresh.isEmpty()) {
            return Page.empty(cursor);
        }
        if (!reached && !cursor.id().isEmpty()) {
            onGap.accept(new FeedGap(feed, cursor, fresh.getFirst().cursor(), visited.size(), next != null && !visited.contains(next)));
        }
        List<FeedItem> page = fresh.subList(0, Math.min(max, fresh.size()));
        return Page.of(page, page.getLast().cursor(), fresh.size() > max);
    }

    private List<FeedItem> dated(FeedDocument document) {
        if (document.undated().isEmpty()) {
            return document.items();
        }
        document.undated().forEach(id -> http.warnOnce("Item " + id + " of feed " + Http.safe(feed)
            + " has no date, so it can't be placed among the others and isn't read"));
        return document.items().stream().filter(item -> !document.undated().contains(item.id())).toList();
    }

    @Override
    public ItemCursor after(String partition, FeedItem entry) {
        return entry.cursor();
    }

    @Override
    public ItemCursor at(String partition, Instant time) {
        return new ItemCursor(time, "");
    }

    @Override
    public ItemCursor latest(String partition) throws Exception {
        return dated(http.document(feed, feed, ACCEPT, FeedDocument::parse)).stream().map(FeedItem::cursor)
            .max(Comparator.naturalOrder()).orElse(ItemCursor.BEGINNING);
    }
}
