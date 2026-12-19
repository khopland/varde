package io.github.khopland.varde.feed.web;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * RFC 5005 sequential archive Atom feed source, ordered by page link chain ({@code self},
 * {@code prev-archive}, {@code next-archive}) and entry position rather than entry timestamps.
 *
 * <p>Unlike {@link WebFeedSource}, which sorts items by {@code <updated>} timestamp and drops
 * undated or back-dated items, {@code AtomArchiveSource} treats the archive page sequence and
 * entry order as authoritative. It supports both forward reading (following {@code next-archive})
 * and backward reading (following {@code prev-archive}, implementing {@link ReverseCursorSource}).
 *
 * <pre>{@code
 * AtomArchiveSource source = AtomArchiveSource.builder(URI.create("https://api.example.com/feed/current"))
 *     .header("Authorization", () -> "Bearer " + tokenProvider.get())
 *     .build();
 * }</pre>
 */
public final class AtomArchiveSource implements ReverseCursorSource<FeedItem, ArchiveCursor> {

    /** Order in which entries appear inside each Atom document. */
    public enum EntryOrder {
        /** RFC 4287 / RFC 5005 standard: newest entry first in the XML document. */
        NEWEST_FIRST,
        /** Chronological order: oldest entry first in the XML document. */
        OLDEST_FIRST
    }

    /** Default maximum pages walked when discovering {@link #beginning} from the head URI. */
    public static final int DEFAULT_MAX_WALK_PAGES = 10_000;
    /** Default maximum Atom document size: 8 MiB. */
    public static final int DEFAULT_MAX_DOCUMENT_SIZE = Http.DEFAULT_MAX_BODY_SIZE;

    private static final Logger LOGGER = LoggerFactory.getLogger(AtomArchiveSource.class);
    private static final String ACCEPT = "application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5";

    private final Map<String, URI> heads;
    private final Map<String, URI> firstPages;
    private final List<String> partitions;
    private final Http.Client client;
    private final Http.Headers headers;
    private final Duration timeout;
    private final EntryOrder entryOrder;
    private final int maxDocumentSize;
    private final int maxWalkPages;
    private final boolean followOtherOrigins;
    private final Map<URI, Cached> cache = new ConcurrentHashMap<>();

    private AtomArchiveSource(Builder builder) {
        this.heads = Map.copyOf(builder.heads);
        this.firstPages = Map.copyOf(builder.firstPages);
        this.partitions = List.copyOf(builder.heads.keySet());
        Http.Headers builtHeaders = builder.headers.build();
        this.client = new Http.Client(builder.client, builder.timeout, builtHeaders);
        this.headers = builtHeaders;
        this.timeout = builder.timeout;
        this.entryOrder = builder.entryOrder;
        this.maxDocumentSize = builder.maxDocumentSize;
        this.maxWalkPages = builder.maxWalkPages;
        this.followOtherOrigins = builder.followOtherOrigins;
    }

    /** Starts a source for one archive Atom feed at its head/current URI, as partition {@value FeedSource#SINGLE}. */
    public static Builder builder(URI headUri) {
        return new Builder(Map.of(SINGLE, Objects.requireNonNull(headUri, "headUri")));
    }

    /** Starts a source for several archive Atom feeds, one per named partition. */
    public static Builder builder(Map<String, URI> headUris) {
        if (headUris.isEmpty()) {
            throw new IllegalArgumentException("A source reads at least one feed");
        }
        return new Builder(headUris);
    }

    @Override
    public String description() {
        return Describe.uris("Atom archive", "Atom archives", heads.values());
    }

    @Override
    public List<String> partitions() {
        return partitions;
    }

    @Override
    public void close() {
        client.close();
        cache.clear();
    }

    @Override
    public CursorCodec<ArchiveCursor> cursors() {
        return ArchiveCursor.CODEC;
    }

    /**
     * Resolves the oldest archive page: uses {@link Builder#firstPage(URI)} if configured,
     * otherwise follows {@code prev-archive} links back from the head document.
     */
    @Override
    public ArchiveCursor beginning(String partition) throws Exception {
        URI head = head(partition);
        URI configuredFirst = firstPages.get(partition);
        if (configuredFirst != null) {
            return ArchiveCursor.startOf(configuredFirst);
        }
        URI at = head;
        Set<URI> visited = new HashSet<>();
        int walked = 0;
        XmlFeeds.ArchiveDocument doc = null;
        while (at != null && walked < maxWalkPages && visited.add(at)) {
            doc = fetch(head, at);
            walked++;
            URI prev = allowedLink(head, doc, doc.prevArchive());
            if (prev == null) {
                return ArchiveCursor.startOf(doc.self());
            }
            at = prev;
        }
        if (doc == null) {
            return ArchiveCursor.startOf(head);
        }
        throw new IllegalStateException("Walked " + walked + " prev-archive pages from " + Describe.safe(head)
            + " without reaching the oldest page; configure firstPage(...) or increase maxWalkPages(...)");
    }

    /**
     * Positions at the newest entry of the head document (or at the start of the head page if empty).
     */
    @Override
    public ArchiveCursor latest(String partition) throws Exception {
        URI head = head(partition);
        XmlFeeds.ArchiveDocument doc = fetch(head, head);
        List<FeedItem> chronological = chronological(doc);
        if (chronological.isEmpty()) {
            return ArchiveCursor.startOf(doc.self());
        }
        return ArchiveCursor.at(doc.self(), chronological.getLast().id());
    }

    @Override
    public Page<FeedItem, ArchiveCursor> read(String partition, ArchiveCursor cursor, int max) throws Exception {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        URI head = head(partition);
        XmlFeeds.ArchiveDocument doc = fetch(head, cursor.page());
        List<FeedItem> chronological = chronological(doc);
        int startIndex = findForwardStart(chronological, cursor.entryId());
        if (startIndex < 0) {
            // Entry rolled off a mutable head page into prev-archive; walk back to locate it.
            XmlFeeds.ArchiveDocument found = locateRolledEntry(head, doc, Objects.requireNonNull(cursor.entryId()));
            if (found != null) {
                doc = found;
                chronological = chronological(doc);
                startIndex = findForwardStart(chronological, cursor.entryId());
            } else {
                startIndex = 0;
            }
        }
        List<FeedItem> remaining = startIndex < chronological.size()
            ? chronological.subList(startIndex, chronological.size())
            : List.of();
        if (!remaining.isEmpty()) {
            int take = Math.min(max, remaining.size());
            List<FeedItem> page = List.copyOf(remaining.subList(0, take));
            URI nextArchive = allowedLink(head, doc, doc.nextArchive());
            boolean more = remaining.size() > take || nextArchive != null;
            return Page.of(page, ArchiveCursor.at(doc.self(), page.getLast().id()), more);
        }
        URI nextArchive = allowedLink(head, doc, doc.nextArchive());
        if (nextArchive == null) {
            ArchiveCursor stable = cursor.entryId() != null
                ? ArchiveCursor.at(doc.self(), cursor.entryId())
                : ArchiveCursor.startOf(doc.self());
            return Page.empty(stable);
        }
        XmlFeeds.ArchiveDocument nextDoc = fetch(head, nextArchive);
        List<FeedItem> nextChron = chronological(nextDoc);
        if (nextChron.isEmpty()) {
            URI afterNext = allowedLink(head, nextDoc, nextDoc.nextArchive());
            return Page.of(List.of(), ArchiveCursor.startOf(nextDoc.self()), afterNext != null);
        }
        int take = Math.min(max, nextChron.size());
        List<FeedItem> page = List.copyOf(nextChron.subList(0, take));
        URI afterNext = allowedLink(head, nextDoc, nextDoc.nextArchive());
        boolean more = nextChron.size() > take || afterNext != null;
        return Page.of(page, ArchiveCursor.at(nextDoc.self(), page.getLast().id()), more);
    }

    @Override
    public Page<FeedItem, ArchiveCursor> readBackward(String partition, ArchiveCursor cursor, int max) throws Exception {
        return readBackward(partition, cursor, null, max);
    }

    @Override
    public Page<FeedItem, ArchiveCursor> readBackward(
        String partition,
        ArchiveCursor cursor,
        @Nullable ArchiveCursor stopAfter,
        int max
    ) throws Exception {
        if (max < 1) {
            throw new IllegalArgumentException("max must be >= 1, not " + max);
        }
        if (cursor.exhausted()) {
            return Page.empty(cursor);
        }
        if (stopAfter != null && cursor.equals(stopAfter)) {
            return Page.empty(stopAfter);
        }
        URI head = head(partition);
        XmlFeeds.ArchiveDocument doc = fetch(head, cursor.page());
        List<FeedItem> newestFirst = newestFirst(doc);
        int startIndex = 0;
        if (cursor.entryId() != null) {
            int found = indexOfId(newestFirst, cursor.entryId());
            if (found < 0) {
                XmlFeeds.ArchiveDocument rolled = locateRolledEntry(head, doc, cursor.entryId());
                if (rolled != null) {
                    doc = rolled;
                    newestFirst = newestFirst(doc);
                    found = indexOfId(newestFirst, cursor.entryId());
                }
            }
            startIndex = found >= 0 ? found : newestFirst.size();
        }
        int endIndex = newestFirst.size();
        boolean hitStop = false;
        if (stopAfter != null) {
            if (stopAfter.entryId() != null) {
                int stopIdx = indexOfId(newestFirst, stopAfter.entryId());
                if (stopIdx >= 0) {
                    if (stopIdx <= startIndex) {
                        return Page.empty(stopAfter);
                    }
                    endIndex = stopIdx;
                    hitStop = true;
                }
            } else if (doc.self().equals(stopAfter.page())) {
                hitStop = true;
            }
        }
        List<FeedItem> remaining = startIndex < endIndex
            ? newestFirst.subList(startIndex, endIndex)
            : List.of();
        URI prevArchive = allowedLink(head, doc, doc.prevArchive());
        if (remaining.isEmpty()) {
            if (hitStop && stopAfter != null) {
                return Page.empty(stopAfter);
            }
            if (prevArchive != null) {
                return Page.of(List.of(), ArchiveCursor.startOf(prevArchive), true);
            }
            return Page.empty(stopAfter != null ? stopAfter : ArchiveCursor.exhausted(doc.self()));
        }
        int take = Math.min(max, remaining.size());
        List<FeedItem> page = List.copyOf(remaining.subList(0, take));
        if (remaining.size() > take) {
            String nextEntry = remaining.get(take).id();
            return Page.of(page, ArchiveCursor.at(doc.self(), nextEntry), true);
        }
        if (hitStop && stopAfter != null) {
            return Page.last(page, stopAfter);
        }
        if (prevArchive != null) {
            return Page.of(page, ArchiveCursor.startOf(prevArchive), true);
        }
        return Page.last(page, stopAfter != null ? stopAfter : ArchiveCursor.exhausted(doc.self()));
    }

    private static int findForwardStart(
        List<FeedItem> chronological,
        @Nullable String entryId
    ) {
        if (entryId == null) {
            return 0;
        }
        int idx = indexOfId(chronological, entryId);
        return idx >= 0 ? idx + 1 : -1;
    }

    private XmlFeeds.@Nullable ArchiveDocument locateRolledEntry(
        URI head,
        XmlFeeds.ArchiveDocument startDoc,
        String entryId
    ) throws Exception {
        URI prev = allowedLink(head, startDoc, startDoc.prevArchive());
        Set<URI> visited = new HashSet<>();
        visited.add(startDoc.self());
        int walked = 0;
        while (prev != null && walked < maxWalkPages && visited.add(prev)) {
            XmlFeeds.ArchiveDocument candidate = fetch(head, prev);
            walked++;
            if (indexOfId(candidate.items(), entryId) >= 0) {
                return candidate;
            }
            prev = allowedLink(head, candidate, candidate.prevArchive());
        }
        return null;
    }

    private static int indexOfId(List<FeedItem> items, String id) {
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i).id().equals(id)) {
                return i;
            }
        }
        return -1;
    }

    private List<FeedItem> chronological(XmlFeeds.ArchiveDocument doc) {
        if (entryOrder == EntryOrder.OLDEST_FIRST) {
            return doc.items();
        }
        List<FeedItem> reversed = new ArrayList<>(doc.items());
        Collections.reverse(reversed);
        return reversed;
    }

    private List<FeedItem> newestFirst(XmlFeeds.ArchiveDocument doc) {
        if (entryOrder == EntryOrder.NEWEST_FIRST) {
            return doc.items();
        }
        List<FeedItem> reversed = new ArrayList<>(doc.items());
        Collections.reverse(reversed);
        return reversed;
    }

    private @Nullable URI allowedLink(URI head, XmlFeeds.ArchiveDocument doc, @Nullable URI link) {
        if (link == null) {
            return null;
        }
        if (Http.isHttp(link) && (followOtherOrigins || Http.sameOrigin(link, head) || Http.sameOrigin(link, doc.address()))) {
            return link;
        }
        LOGGER.warn("Atom archive {} links to {}, which isn't followed", Describe.safe(head), Describe.safe(link));
        return null;
    }

    private record Cached(@Nullable String etag, @Nullable String lastModified, XmlFeeds.ArchiveDocument document) {}

    private XmlFeeds.ArchiveDocument fetch(URI head, URI address) throws Exception {
        Cached cached = cache.get(address);
        Http.Headers sent = Http.sameOrigin(head, address) ? headers : Http.Headers.EMPTY;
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
        XmlFeeds.ArchiveDocument doc = XmlFeeds.parseArchiveAtom(Http.body(response, maxDocumentSize), response.uri());
        String etag = response.headers().firstValue("ETag").orElse(null);
        String lastModified = response.headers().firstValue("Last-Modified").orElse(null);
        if (etag != null || lastModified != null) {
            if (cache.size() > 64) {
                cache.clear();
            }
            cache.put(address, new Cached(etag, lastModified, doc));
        } else {
            cache.remove(address);
        }
        return doc;
    }

    private URI head(String partition) {
        URI uri = heads.get(partition);
        if (uri == null) {
            throw new IllegalArgumentException("No Atom archive feed for partition '" + partition + "', only " + partitions);
        }
        return uri;
    }

    @Override
    public String toString() {
        return "AtomArchiveSource" + heads;
    }

    /** Sets up an {@link AtomArchiveSource}. */
    public static final class Builder {

        private final Map<String, URI> heads;
        private final Map<String, URI> firstPages = new LinkedHashMap<>();
        private final Http.Headers.Builder headers = new Http.Headers.Builder();
        private @Nullable HttpClient client;
        private Duration timeout = Duration.ofSeconds(30);
        private EntryOrder entryOrder = EntryOrder.NEWEST_FIRST;
        private int maxDocumentSize = DEFAULT_MAX_DOCUMENT_SIZE;
        private int maxWalkPages = DEFAULT_MAX_WALK_PAGES;
        private boolean followOtherOrigins;

        private Builder(Map<String, URI> heads) {
            Map<String, URI> copy = new LinkedHashMap<>();
            heads.forEach((partition, uri) -> {
                if (Objects.requireNonNull(partition, "partition").isBlank()) {
                    throw new IllegalArgumentException("A partition's name can't be blank");
                }
                copy.put(partition, Objects.requireNonNull(uri, "headUri"));
            });
            this.heads = copy;
        }

        /** Known oldest/first archive page URI for single-partition sources (avoids walking {@code prev-archive}). */
        public Builder firstPage(URI firstPage) {
            return firstPage(SINGLE, firstPage);
        }

        /** Known oldest/first archive page URI for a named partition. */
        public Builder firstPage(String partition, URI firstPage) {
            firstPages.put(Objects.requireNonNull(partition, "partition"), Objects.requireNonNull(firstPage, "firstPage"));
            return this;
        }

        /** Order of entries within each archive document. Defaults to {@link EntryOrder#NEWEST_FIRST}. */
        public Builder entryOrder(EntryOrder entryOrder) {
            this.entryOrder = Objects.requireNonNull(entryOrder, "entryOrder");
            return this;
        }

        public Builder client(HttpClient client) {
            this.client = Objects.requireNonNull(client, "client");
            return this;
        }

        public Builder header(String name, String value) {
            headers.put(name, value);
            return this;
        }

        public Builder header(String name, Supplier<String> value) {
            headers.put(name, value);
            return this;
        }

        public Builder headers(Supplier<Map<String, String>> supplier) {
            headers.addAll(supplier);
            return this;
        }

        public Builder timeout(Duration timeout) {
            if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("A timeout must be positive, not " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        public Builder maxDocumentSize(int bytes) {
            if (bytes < 1) {
                throw new IllegalArgumentException("A document is at least a byte, not " + bytes);
            }
            this.maxDocumentSize = bytes;
            return this;
        }

        public Builder maxWalkPages(int pages) {
            if (pages < 1) {
                throw new IllegalArgumentException("maxWalkPages must be >= 1, not " + pages);
            }
            this.maxWalkPages = pages;
            return this;
        }

        public Builder followOtherOrigins() {
            this.followOtherOrigins = true;
            return this;
        }

        public AtomArchiveSource build() {
            return new AtomArchiveSource(this);
        }
    }
}
