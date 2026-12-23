package io.github.khopland.varde.feed.web;

import java.net.URI;
import java.util.Objects;

import io.github.khopland.varde.feed.source.CursorCodec;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Where an {@link AtomArchiveSource} is read from: a document and the entry reached in it. Stored as the address, and the
 * entry's id after a space.
 *
 * @param page    the document's address, as it gives it itself
 * @param entryId the entry reached, null at the start of the document, or empty once a backward read has been through
 *                the oldest one
 */
@Experimental
public record ArchiveCursor(URI page, @Nullable String entryId) {

    static final CursorCodec<ArchiveCursor> CODEC = CursorCodec.of(
        cursor -> cursor.entryId == null ? cursor.page.toString() : cursor.page + " " + cursor.entryId,
        text -> {
            String[] parts = text.split(" ", 2);
            return new ArchiveCursor(URI.create(parts[0]), parts.length > 1 ? parts[1] : null);
        });

    public ArchiveCursor {
        Objects.requireNonNull(page, "page");
    }

    /** Whether a backward read has been through the oldest document. */
    public boolean exhausted() {
        return "".equals(entryId);
    }
}
