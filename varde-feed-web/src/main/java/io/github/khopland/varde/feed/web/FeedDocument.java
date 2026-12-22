package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * One document of a web feed.
 *
 * @param items   its items as written
 * @param undated the ids of those without a date, which got the feed's own instead
 * @param address where it was read
 * @param self    what it says its own address is
 * @param older   the document with older items, if there is one: anything the feed cares to write, so check it before
 *                fetching it, as {@link Http#link} does
 * @param newer   the document with newer items
 */
record FeedDocument(List<FeedItem> items, List<String> undated, URI address, URI self, @Nullable URI older, @Nullable URI newer) {

    /** An Atom, RSS 1.0 or 2.0, or JSON Feed document, told apart by what it starts with. */
    static FeedDocument parse(byte[] body, URI address) throws Exception {
        String start = new String(body, 0, Math.min(body.length, 100), StandardCharsets.UTF_8).replace("\uFEFF", "").stripLeading();
        return start.startsWith("{") || start.startsWith("[") ? JsonFeeds.parse(body, address) : XmlFeeds.parse(body, address);
    }

    /** The items of a document, collected. */
    static final class Items {
        private final URI address;
        private final Instant fallback;
        private final List<FeedItem> items = new ArrayList<>();
        private final List<String> undated = new ArrayList<>();

        /** @param feedTime the time of the feed itself, for items without one */
        Items(URI address, @Nullable Instant feedTime) {
            this.address = address;
            this.fallback = Objects.requireNonNullElse(feedTime, Instant.EPOCH);
        }

        void add(@Nullable String id, @Nullable Instant time, @Nullable Instant published, @Nullable String title,
                 @Nullable String href, @Nullable String summary, @Nullable String content, String raw) {
            URI resolved = Http.resolve(address, href);
            String link = resolved != null ? resolved.toString() : href;
            String known = id != null ? id : link != null ? link : hash(title, summary, content);
            if (time == null) {
                undated.add(known);
            }
            items.add(new FeedItem(known, time != null ? time : fallback, published, title, link, summary, content, raw));
        }

        FeedDocument document(@Nullable URI self, @Nullable URI older, @Nullable URI newer) {
            return new FeedDocument(List.copyOf(items), List.copyOf(undated), address, self != null ? self : address, older, newer);
        }
    }

    /** An id for an item that has none: a hash of what it says. */
    private static String hash(@Nullable String... parts) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String part : parts) {
                digest.update((part == null ? "" : part).getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0);
            }
            return "sha256:" + HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JDK has SHA-256", e);
        }
    }

    static @Nullable String blankToNull(@Nullable String text) {
        return text == null || text.isBlank() ? null : text.strip();
    }
}
