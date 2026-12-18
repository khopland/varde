package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.util.Objects;

import io.github.khopland.varde.feed.source.CursorCodec;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Position in an RFC 5005 sequential archive Atom feed: an archive page URI and the entry id
 * reached on that page (or {@code null} when positioned at the start of the page).
 *
 * @param page      archive page URI (typically the page's {@code rel="self"} link)
 * @param entryId   entry id on {@code page}, or {@code null} before any entry on the page
 * @param exhausted {@code true} only when a backward scan has finished the oldest entry on the oldest page
 */
public record ArchiveCursor(URI page, @Nullable String entryId, boolean exhausted) {

    public ArchiveCursor {
        Objects.requireNonNull(page, "page");
    }

    /** Cursor at the start of {@code page} (before its first entry in forward mode, or at its newest in backward mode). */
    public static ArchiveCursor startOf(URI page) {
        return new ArchiveCursor(page, null, false);
    }

    /** Cursor positioned at {@code entryId} on {@code page}. */
    public static ArchiveCursor at(URI page, String entryId) {
        return new ArchiveCursor(page, Objects.requireNonNull(entryId, "entryId"), false);
    }

    /** Cursor marking that a backward scan has exhausted {@code page} and no older archive page exists. */
    public static ArchiveCursor exhausted(URI page) {
        return new ArchiveCursor(page, null, true);
    }

    /** JSON codec for durable cursor persistence. */
    public static final CursorCodec<ArchiveCursor> CODEC = new CursorCodec<>() {
        @Override
        public String encode(ArchiveCursor cursor) {
            Objects.requireNonNull(cursor, "cursor");
            JsonMapper mapper = JsonMapper.shared();
            ObjectNode node = mapper.createObjectNode();
            node.put("page", cursor.page().toString());
            if (cursor.entryId() != null) {
                node.put("entry", cursor.entryId());
            }
            if (cursor.exhausted()) {
                node.put("exhausted", true);
            }
            return mapper.writeValueAsString(node);
        }

        @Override
        public ArchiveCursor decode(String text) {
            Objects.requireNonNull(text, "text");
            try {
                JsonNode node = JsonMapper.shared().readTree(text);
                JsonNode pageNode = node.get("page");
                if (pageNode == null || !pageNode.isString()) {
                    throw new IllegalArgumentException("Missing 'page' in ArchiveCursor: " + text);
                }
                URI page = URI.create(pageNode.asString());
                JsonNode entryNode = node.get("entry");
                String entry = entryNode != null && entryNode.isString() ? entryNode.asString() : null;
                boolean exhausted = node.has("exhausted") && node.get("exhausted").asBoolean(false);
                return new ArchiveCursor(page, entry, exhausted);
            } catch (IllegalArgumentException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalArgumentException("Not a valid ArchiveCursor: " + text, e);
            }
        }
    };
}
