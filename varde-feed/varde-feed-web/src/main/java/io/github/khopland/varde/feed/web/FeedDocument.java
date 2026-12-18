package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * One document of a web feed: its items as written, the items it had to leave out for want of a
 * date, its own address, and the address it gives for the document with older items, if there is one:
 * anything the feed cares to write, so check it before fetching it.
 */
record FeedDocument(List<FeedItem> items, List<String> undated, URI address, @Nullable URI older) {

    FeedDocument {
        items = List.copyOf(items);
        undated = List.copyOf(undated);
    }

    /** An Atom, RSS 1.0 or 2.0, or JSON Feed document, told apart by what it starts with. */
    static FeedDocument parse(byte[] body, URI address) throws Exception {
        int first = firstSignificant(body);
        if (first < body.length && (body[first] == '{' || body[first] == '[')) {
            return JsonFeeds.parse(body, address);
        }
        return XmlFeeds.parse(body, address);
    }

    private static int firstSignificant(byte[] body) {
        int i = body.length >= 3 && (body[0] & 0xFF) == 0xEF && (body[1] & 0xFF) == 0xBB && (body[2] & 0xFF) == 0xBF ? 3 : 0;
        while (i < body.length && Character.isWhitespace(body[i])) {
            i++;
        }
        return i;
    }

    /** A link resolved against the document's address, or as written if it can't be. */
    static @Nullable String resolve(URI address, @Nullable String link) {
        if (link == null || link.isBlank()) {
            return null;
        }
        try {
            return address.resolve(link.strip()).toString();
        } catch (IllegalArgumentException e) {
            return link.strip();
        }
    }

    /** The address of an older document, resolved; null if there is none or it isn't an address. */
    static @Nullable URI older(URI address, @Nullable String link) {
        String resolved = resolve(address, link);
        if (resolved == null) {
            return null;
        }
        try {
            return URI.create(resolved);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** An id for an item that has none: a hash of what it says. */
    static String hashId(@Nullable String... parts) {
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
