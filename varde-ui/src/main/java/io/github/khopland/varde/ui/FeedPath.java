package io.github.khopland.varde.ui;

import java.util.Arrays;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** {@code /api/feeds/{feed}[/partitions/{partition}][/{action}]}. */
record FeedPath(String feed, @Nullable String partition, String action) {

    private static final String PREFIX = "/api/feeds/";

    /** Null if {@code path} is another. */
    static @Nullable FeedPath of(String path) {
        List<String> parts = path.startsWith(PREFIX) ? Arrays.asList(path.substring(PREFIX.length()).split("/", -1)) : List.of("");
        if (parts.contains("")) {
            return null;
        }
        boolean one = parts.size() > 2 && parts.get(1).equals("partitions");
        return new FeedPath(UiHttp.decodePathSegment(parts.getFirst()), one ? UiHttp.decodePathSegment(parts.get(2)) : null,
            String.join("/", parts.subList(one ? 3 : 1, parts.size())));
    }
}
