package io.github.khopland.varde.feed.web;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.Bounded;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.SeeksToLatest;
import io.github.khopland.varde.feed.source.TimeSeekable;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An Atom, RSS or JSON Feed document read as a feed: its items, in order of their
 * {@linkplain FeedItem#time() time}, from the oldest not yet read.
 *
 * <pre>{@code
 * WebFeedSource releases = WebFeedSource.builder(URI.create("https://example.com/releases.atom")).build();
 * Feeds.of(Feed.builder("releases", releases)
 *     .into(RELEASES, item -> Creation.of(item.id(), item.title()).withDedupKey(item.cursor().toString()))
 *     .pollInterval(Duration.ofMinutes(1))
 *     .build());
 * }</pre>
 *
 * <p>A web feed shows only its newest items. Each read fetches the document, and if every item in
 * it is newer than the cursor, walks back through the documents it links to (RFC 5005's
 * {@code next} or {@code prev-archive} link, JSON Feed's {@code next_url}) until it reaches the
 * cursor or has read {@linkplain Builder#maxPages the most documents it may}. If it can't reach
 * the cursor, more items were added since the last read than the feed keeps, and some may never be
 * read: that {@link FeedGap} goes to {@linkplain Builder#onGap the gap handler}, which logs it
 * unless set otherwise, and reading goes on from the oldest item there is. The newest document is
 * fetched with {@code If-None-Match} and {@code If-Modified-Since}, so a feed that hasn't changed
 * costs a {@code 304}.
 *
 * <p>Items are read in order of their time and then their id, and the cursor is the last item's
 * time and id, so the source is {@link Bounded} (partitions can be replayed), {@link TimeSeekable}
 * and {@link SeeksToLatest}. An item that is updated gets a later time, and is read again; give
 * its tasks a dedup key from {@link FeedItem#cursor()} rather than the id alone if updates are to
 * be handled. An item with an earlier time than one already read, as a back-dated item has, is
 * never read. Items with no date are left out, with a warning.
 *
 * <p>What a document links to is the feed's say, so links are followed only over HTTP and to the origin
 * of the feed or of the document itself, unless {@linkplain Builder#followOtherOrigins told otherwise}.
 * The source's {@linkplain Builder#header headers} are only ever sent to the feed's own origin, also
 * when it redirects or links elsewhere.
 *
 * <p>Each partition is one feed: one, {@value FeedSource#SINGLE}, for {@link #builder(URI)}, or
 * one per address for {@link #builder(Map)}.
 */
public final class WebFeedSource implements CursorSource<FeedItem, ItemCursor>, Bounded<FeedItem, ItemCursor>,
    TimeSeekable<ItemCursor>, SeeksToLatest<ItemCursor> {

    /** How many documents a read walks through unless set: the newest and nine older. */
    public static final int DEFAULT_MAX_PAGES = 10;
    /** How large a document may be unless set: 8 MiB. */
    public static final int DEFAULT_MAX_DOCUMENT_SIZE = Http.DEFAULT_MAX_BODY_SIZE;

    private static final Logger LOGGER = LoggerFactory.getLogger(WebFeedSource.class);
    private static final String ACCEPT = "application/atom+xml, application/rss+xml, application/feed+json, application/json;q=0.9, "
        + "application/xml;q=0.8, text/xml;q=0.8, */*;q=0.5";
    private static final Comparator<FeedItem> ORDER = Comparator.comparing(FeedItem::cursor);
    private static final int WARNINGS_REMEMBERED = 1000;

    private final Map<String, URI> feeds;
    private final List<String> partitions;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;
    private final int maxPages;
    private final int maxDocumentSize;
    private final boolean followOtherOrigins;
    private final Consumer<FeedGap> onGap;
    private final Map<URI, Cached> newest = new ConcurrentHashMap<>();
    private final Set<String> warned = Collections.synchronizedSet(Collections.newSetFromMap(new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > WARNINGS_REMEMBERED;
        }
    }));

    private WebFeedSource(Builder builder) {
        this.feeds = Map.copyOf(builder.feeds);
        Http.Headers builtHeaders = builder.headers.build();
        this.client = new Http.Client(builder.client, builder.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = builder.timeout;
        this.maxPages = builder.maxPages;
        this.maxDocumentSize = builder.maxDocumentSize;
        this.followOtherOrigins = builder.followOtherOrigins;
        this.onGap = builder.onGap;
        this.partitions = List.copyOf(builder.feeds.keySet());
    }

    /** Starts a source for one feed, read as the partition {@value FeedSource#SINGLE}. */
    public static Builder builder(URI feed) {
        return new Builder(Map.of(SINGLE, Objects.requireNonNull(feed, "feed")));
    }

    /** Starts a source for several feeds, each the partition it is named by here. */
    public static Builder builder(Map<String, URI> feeds) {
        if (feeds.isEmpty()) {
            throw new IllegalArgumentException("A source reads at least one feed");
        }
        return new Builder(feeds);
    }

    /** The address of a partition's feed. */
    public URI feed(String partition) {
        URI feed = feeds.get(partition);
        if (feed == null) {
            throw new IllegalArgumentException("No feed is read as partition '" + partition + "', only " + partitions);
        }
        return feed;
    }

    /** Its feeds' URLs, without credentials or queries. */
    @Override
    public String description() {
        return Describe.uris("Feed", "Feeds", feeds.values());
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public void close() {
        client.close();
        newest.clear();
    }

    @Override
    public CursorCodec<ItemCursor> cursors() {
        return ItemCursor.CODEC;
    }

    /** {@link ItemCursor#BEGINNING}: as far back as the feed goes. */
    @Override
    public ItemCursor beginning(String partition) {
        return ItemCursor.BEGINNING;
    }

    @Override
    public Page<FeedItem, ItemCursor> read(String partition, ItemCursor cursor, int max) throws Exception {
        URI feed = feed(partition);
        Map<String, FeedItem> byId = new LinkedHashMap<>();
        Set<URI> visited = new HashSet<>();
        URI next = feed;
        int pages = 0;
        boolean reached = false;
        while (next != null && pages < maxPages && visited.add(next)) {
            FeedDocument document = fetch(feed, next, pages == 0);
            pages++;
            document.items().forEach(item -> byId.merge(item.id(), item, (first, second) -> first.time().isAfter(second.time()) ? first : second));
            if (document.items().isEmpty()) {
                next = null;
                break;
            }
            ItemCursor oldest = document.items().stream().map(FeedItem::cursor).min(Comparator.naturalOrder()).orElseThrow();
            if (oldest.compareTo(cursor) <= 0) {
                reached = true;
                break;
            }
            next = older(feed, document);
        }
        List<FeedItem> fresh = byId.values().stream().filter(cursor::before).sorted(ORDER).toList();
        if (!reached && cursor.afterItem() && !fresh.isEmpty()) {
            onGap.accept(new FeedGap(partition, feed, cursor, fresh.getFirst().cursor(), pages, next != null && !visited.contains(next)));
        }
        if (fresh.isEmpty()) {
            return Page.empty(cursor);
        }
        List<FeedItem> page = fresh.subList(0, Math.min(max, fresh.size()));
        return Page.of(page, page.getLast().cursor(), fresh.size() > max);
    }

    /** {@link FeedItem#cursor()}: its time and id. */
    @Override
    public ItemCursor after(String partition, FeedItem entry) {
        return entry.cursor();
    }

    @Override
    public int compare(String partition, ItemCursor left, ItemCursor right) {
        return left.compareTo(right);
    }

    /** {@link ItemCursor#at(Instant)}: before every item at or after the time. */
    @Override
    public ItemCursor at(String partition, Instant time) {
        return ItemCursor.at(time);
    }

    /** After the newest item of the feed's newest document. */
    @Override
    public ItemCursor latest(String partition) throws Exception {
        return fetch(feed(partition), feed(partition), true).items().stream().map(FeedItem::cursor).max(Comparator.naturalOrder()).orElse(ItemCursor.BEGINNING);
    }

    /** The document with older items this one links to, or null if there is none or it isn't one to follow. */
    private @Nullable URI older(URI feed, FeedDocument document) {
        URI older = document.older();
        if (older == null || (Http.isHttp(older)
            && (followOtherOrigins || Http.sameOrigin(older, feed) || Http.sameOrigin(older, document.address())))) {
            return older;
        }
        if (warned.add("link " + feed + " " + (Http.isHttp(older) ? Http.origin(older) : older.getScheme()))) {
            LOGGER.warn("Feed {} links to older items at {}, which isn't followed: {}", Describe.safe(feed), Describe.safe(older),
                Http.isHttp(older) ? "it is another origin; see WebFeedSource.Builder.followOtherOrigins()" : "it isn't an HTTP address");
        }
        return null;
    }

    private record Cached(@Nullable String etag, @Nullable String lastModified, FeedDocument document) {
    }

    private FeedDocument fetch(URI feed, URI address, boolean newestDocument) throws Exception {
        Cached cached = newestDocument ? newest.get(address) : null;
        Http.Headers sent = Http.sameOrigin(feed, address) ? headers : Http.Headers.EMPTY;
        HttpResponse<InputStream> response = Http.get(client.get(), address, timeout, sent, request -> {
            request.header("Accept", ACCEPT);
            if (cached != null && cached.etag() != null) {
                request.header("If-None-Match", cached.etag());
            }
            if (cached != null && cached.lastModified() != null) {
                request.header("If-Modified-Since", cached.lastModified());
            }
        });
        if (response.statusCode() == 304 && cached != null) {
            Http.discard(response);
            return cached.document();
        }
        if (response.statusCode() / 100 != 2) {
            throw Http.failed(response);
        }
        FeedDocument document = FeedDocument.parse(Http.body(response, maxDocumentSize), response.uri());
        if (newestDocument) {
            String etag = response.headers().firstValue("ETag").orElse(null);
            String lastModified = response.headers().firstValue("Last-Modified").orElse(null);
            if (etag != null || lastModified != null) {
                newest.put(address, new Cached(etag, lastModified, document));
            } else {
                newest.remove(address);
            }
        }
        for (String id : document.undated()) {
            if (warned.add("undated " + address + " " + id)) {
                LOGGER.warn("Item {} of feed {} has no date, so it can't be placed among the others and isn't read", id, address);
            }
        }
        return document;
    }

    @Override
    public String toString() {
        return "WebFeedSource" + feeds;
    }

    /** Sets up a {@link WebFeedSource}. */
    public static final class Builder {

        private final Map<String, URI> feeds;
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);
        private int maxPages = DEFAULT_MAX_PAGES;
        private int maxDocumentSize = DEFAULT_MAX_DOCUMENT_SIZE;
        private boolean followOtherOrigins;
        private Consumer<FeedGap> onGap = gap -> LOGGER.warn("{}", gap);

        private Builder(Map<String, URI> feeds) {
            Map<String, URI> copy = new LinkedHashMap<>();
            feeds.forEach((partition, feed) -> {
                if (Objects.requireNonNull(partition, "partition").isBlank()) {
                    throw new IllegalArgumentException("A partition's name can't be blank");
                }
                copy.put(partition, Objects.requireNonNull(feed, "feed"));
            });
            this.feeds = copy;
        }

        /**
         * The HTTP client to fetch with. One of the source's own unless set, which is shut down when the
         * source closes. The source follows redirects itself, so with a {@link #header} the client may
         * not: it would send the header along to other origins.
         */
        public Builder client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        /** A header every request to the feed's own origin carries, such as {@code Authorization}. Others never get it. */
        public Builder header(String name, String value) {
            headers.put(name, value);
            return this;
        }

        /**
         * A header evaluated fresh on each request to the feed's own origin (for example, a rotating
         * OAuth2, STS, or PSAT bearer token). Returning {@code null} omits the header for that request.
         */
        public Builder header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        /**
         * Dynamic headers evaluated fresh on each request to the feed's own origin.
         */
        public Builder headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
            return this;
        }

        /** How long a request may take, and its own client's connection. 30 seconds unless set. */
        public Builder timeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("A timeout must be positive, not " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        /**
         * How many documents a read may fetch, the newest and the older ones it links to, before it
         * gives up reaching the cursor. Also how far back a read from the beginning goes. Ten unless set.
         */
        public Builder maxPages(int pages) {
            if (pages < 1) {
                throw new IllegalArgumentException("A read fetches at least one document, not " + pages);
            }
            this.maxPages = pages;
            return this;
        }

        /** How large a document may be, in bytes; a larger one fails the read. 8 MiB unless set. */
        public Builder maxDocumentSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("A document is at least a byte, not " + bytes);
            }
            this.maxDocumentSize = bytes;
            return this;
        }

        /**
         * Also follows links to older documents on other origins, for a feed that keeps its archive on
         * another host. They are chosen by whoever writes the feed and fetched from this node's network,
         * so set it only for feeds you trust. The source's {@linkplain #header headers} aren't sent there.
         */
        public Builder followOtherOrigins() {
            this.followOtherOrigins = true;
            return this;
        }

        /**
         * What is done when a read finds a {@link FeedGap}: logged as a warning unless set. A handler
         * that throws fails the read, which is retried with backoff and stops the partition until
         * an operator moves its cursor; see {@link #failOnGap()}.
         */
        public Builder onGap(Consumer<FeedGap> handler) {
            this.onGap = Objects.requireNonNull(handler, "handler");
            return this;
        }

        /** A gap fails the read, so the partition stops until an operator moves its cursor past it. */
        public Builder failOnGap() {
            return onGap(gap -> {
                throw new IllegalStateException(gap.toString());
            });
        }

        /** The source. */
        public WebFeedSource build() {
            return new WebFeedSource(this);
        }
    }
}
