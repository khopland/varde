package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.feed.source.ReverseCursorSource;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * An archived Atom feed (RFC 5005), read in the order of its documents and of the entries in them, forward along their
 * {@code next-archive} links or backward along {@code prev-archive}. Unlike {@link WebFeedSource}, which goes by the
 * entries' times, it reads entries that are back-dated or have no date too.
 */
@Experimental
public final class AtomArchiveSource implements ReverseCursorSource<FeedItem, ArchiveCursor> {

    private static final String ACCEPT = "application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.5";

    private final URI head;
    private final @Nullable URI firstPage;
    private final Http http;
    private final boolean oldestFirst;
    private final int maxPages;

    private AtomArchiveSource(URI head, @Nullable URI firstPage, Http http, boolean oldestFirst, int maxPages) {
        this.head = head;
        this.firstPage = firstPage;
        this.http = http;
        this.oldestFirst = oldestFirst;
        this.maxPages = maxPages;
    }

    /** @param head the address of the feed's current document */
    public static AtomArchiveSource of(String head, HttpOption... http) {
        return new AtomArchiveSource(URI.create(head), null, new Http(http), false, 10_000);
    }

    /** This source, whose oldest document is known. Without it, starting from the beginning walks back to find it. */
    public AtomArchiveSource firstPage(String firstPage) {
        return new AtomArchiveSource(head, URI.create(firstPage), http, oldestFirst, maxPages);
    }

    /** This source, whose documents have their oldest entry first, rather than the newest as RFC 4287 has it. */
    public AtomArchiveSource oldestFirst() {
        return new AtomArchiveSource(head, firstPage, http, true, maxPages);
    }

    /** This source walking back this many documents for the oldest one, or for an entry that has been archived. 10,000 unless set. */
    public AtomArchiveSource maxPages(int pages) {
        return new AtomArchiveSource(head, firstPage, http, oldestFirst, pages);
    }

    @Override
    public String description() {
        return "Atom archive " + Http.safe(head);
    }

    @Override
    public void close() {
        http.close();
    }

    @Override
    public CursorCodec<ArchiveCursor> cursors() {
        return ArchiveCursor.CODEC;
    }

    /** The start of {@linkplain #firstPage the first document}, or of the oldest that the others link back to. */
    @Override
    public ArchiveCursor beginning(String partition) throws Exception {
        if (firstPage != null) {
            return new ArchiveCursor(firstPage, null);
        }
        FeedDocument document = fetch(head);
        Set<URI> visited = new HashSet<>(Set.of(head));
        for (URI older = older(document); older != null && visited.add(older); older = older(document)) {
            if (visited.size() > maxPages) {
                throw new IllegalStateException("The oldest document of " + Http.safe(head) + " is more than " + maxPages
                    + " back; set firstPage(...) or raise maxPages(...)");
            }
            document = fetch(older);
        }
        return new ArchiveCursor(document.self(), null);
    }

    /** The newest entry of the current document. */
    @Override
    public ArchiveCursor latest(String partition) throws Exception {
        FeedDocument document = fetch(head);
        List<FeedItem> items = items(document, false);
        return new ArchiveCursor(document.self(), items.isEmpty() ? null : items.getLast().id());
    }

    @Override
    public Page<FeedItem, ArchiveCursor> read(String partition, ArchiveCursor cursor, int max) throws Exception {
        FeedDocument document = find(cursor);
        List<FeedItem> items = items(document, false);
        items = items.subList(indexOf(items, cursor.entryId()) + 1, items.size());
        String at = cursor.entryId();
        URI newer = newer(document);
        if (items.isEmpty() && newer != null) {
            document = fetch(newer);
            items = items(document, false);
            at = null;
            newer = newer(document);
        }
        List<FeedItem> page = items.subList(0, Math.min(max, items.size()));
        return Page.of(page, new ArchiveCursor(document.self(), page.isEmpty() ? at : page.getLast().id()),
            items.size() > max || newer != null);
    }

    @Override
    public Page<FeedItem, ArchiveCursor> readBackward(String partition, ArchiveCursor cursor, @Nullable ArchiveCursor stopAfter, int max)
            throws Exception {
        if (cursor.exhausted() || cursor.equals(stopAfter)) {
            return Page.empty(cursor);
        }
        FeedDocument document = find(cursor);
        List<FeedItem> items = items(document, true);
        int from = cursor.entryId() == null ? 0 : indexOf(items, cursor.entryId());
        int stop = stopAfter == null ? -1 : stopAfter.entryId() != null ? indexOf(items, stopAfter.entryId())
            : document.self().equals(stopAfter.page()) ? items.size() : -1;
        int end = stop < 0 ? items.size() : stop;
        // Nothing is left of a document that has lost the entry
        items = items.subList(from < 0 ? end : Math.min(from, end), end);
        if (items.size() > max) {
            return Page.more(items.subList(0, max), new ArchiveCursor(document.self(), items.get(max).id()));
        }
        URI older = stop < 0 ? older(document) : null;
        return older != null ? Page.more(items, new ArchiveCursor(older, null))
            : Page.last(items, stopAfter != null ? stopAfter : new ArchiveCursor(document.self(), ""));
    }

    /** The document that has the cursor's entry now: the one it was read in, or an older one it was archived to since. */
    private FeedDocument find(ArchiveCursor cursor) throws Exception {
        FeedDocument first = fetch(cursor.page());
        String id = cursor.entryId();
        FeedDocument document = first;
        Set<URI> visited = new HashSet<>(Set.of(cursor.page()));
        while (id != null && indexOf(document.items(), id) < 0) {
            URI older = older(document);
            if (older == null || visited.size() > maxPages || !visited.add(older)) {
                return first;
            }
            document = fetch(older);
        }
        return document;
    }

    private static int indexOf(List<FeedItem> items, @Nullable String id) {
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i).id().equals(id)) {
                return i;
            }
        }
        return -1;
    }

    private List<FeedItem> items(FeedDocument document, boolean newestFirst) {
        return newestFirst == oldestFirst ? document.items().reversed() : document.items();
    }

    private @Nullable URI older(FeedDocument document) {
        return http.link(head, document.address(), document.older());
    }

    private @Nullable URI newer(FeedDocument document) {
        return http.link(head, document.address(), document.newer());
    }

    private FeedDocument fetch(URI address) throws Exception {
        return http.document(head, address, ACCEPT, XmlFeeds::parse);
    }
}
