package io.github.khopland.varde.ui;

import java.io.IOException;
import java.util.Objects;

import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.VardeFeeds;

import com.sun.net.httpserver.HttpExchange;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;

/**
 * HTTP handler for live {@link VardeFeeds} admin operations on {@code /api/feeds/*}:
 * peek, poll-now, reset, complete, seek, skip-failing, clear-dedup, and replay start/cancel.
 *
 * <p>Feed and partition pause/resume go through {@link VardeFeeds} for the feeds it has registered;
 * {@link VardeUiServer} pauses other feeds in SQL, so a standalone dashboard works without one.
 */
final class FeedsUiHandler implements FeedsUiEndpoint {

    private final VardeFeeds feeds;

    FeedsUiHandler(VardeFeeds feeds) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
    }

    private FeedAdmin admin() {
        return feeds.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT);
    }

    @Override
    public boolean manages(String feed) {
        return feeds.feeds().stream().anyMatch(f -> f.name().equals(feed));
    }

    @Override
    public void setPaused(
        String feed, @Nullable String partition, boolean paused, @Nullable String reason, String pausedBy
    ) {
        if (partition == null) {
            if (paused) {
                admin().pause(feed, reason, pausedBy);
            } else {
                admin().resume(feed);
            }
        } else if (paused) {
            admin().pause(feed, partition, reason, pausedBy);
        } else {
            admin().resume(feed, partition);
        }
    }

    @Override
    public boolean handleGet(HttpExchange ex, String path) throws IOException {
        if (!path.startsWith("/api/feeds/") || !path.endsWith("/peek")) {
            return false;
        }
        String inner = path.substring("/api/feeds/".length(), path.length() - "/peek".length());
        int marker = inner.indexOf("/partitions/");
        if (marker <= 0) {
            return false;
        }
        String feedRaw = inner.substring(0, marker);
        String partitionRaw = inner.substring(marker + "/partitions/".length());
        if (feedRaw.isEmpty() || feedRaw.indexOf('/') >= 0
            || partitionRaw.isEmpty() || partitionRaw.indexOf('/') >= 0) {
            return false;
        }
        String feed = UiHttp.decodePathSegment(feedRaw);
        String partition = UiHttp.decodePathSegment(partitionRaw);
        String query = ex.getRequestURI().getRawQuery();
        String from = UiHttp.parseQueryParam(query, "from");
        String cursor = UiHttp.parseQueryParam(query, "cursor");
        int limit = UiHttp.parseQueryInt(query, "limit", 20);
        boolean backward = "true".equalsIgnoreCase(UiHttp.parseQueryParam(query, "backward"));

        try {
            PeekPage<?> page = admin().peek(feed, partition, from, cursor, limit, backward);
            UiHttp.sendJson(ex, 200, serializePeekPage(page));
            return true;
        } catch (UnsupportedOperationException e) {
            sendBadRequest(ex, e);
            return true;
        }
    }

    @Override
    public boolean handlePost(HttpExchange ex, String path) throws IOException {
        if (!path.startsWith("/api/feeds/")) {
            return false;
        }
        String rest = path.substring("/api/feeds/".length());
        int firstSlash = rest.indexOf('/');
        if (firstSlash <= 0 || firstSlash == rest.length() - 1) {
            return false;
        }
        String feed = UiHttp.decodePathSegment(rest.substring(0, firstSlash));
        String tail = rest.substring(firstSlash + 1);
        String query = ex.getRequestURI().getRawQuery();

        try {
            // Feed-level actions
            if ("poll-now".equals(tail)) {
                admin().pollNow(feed);
                UiHttp.sendJson(ex, 200, "{\"triggered\":true}");
                return true;
            }
            if ("reset".equals(tail)) {
                admin().resetAndRestart(feed);
                UiHttp.sendJson(ex, 200, "{\"reset\":true}");
                return true;
            }
            if ("complete".equals(tail)) {
                admin().complete(feed);
                UiHttp.sendJson(ex, 200, "{\"completed\":true}");
                return true;
            }
            if ("skip-failing".equals(tail)) {
                int count = UiHttp.parseQueryInt(query, "count", 1);
                admin().skipFailing(feed, count);
                UiHttp.sendJson(ex, 200, "{\"skipped\":" + count + "}");
                return true;
            }
            if ("dedup/clear".equals(tail)) {
                int cleared = admin().clearDeduplicationKeys(feed);
                UiHttp.sendJson(ex, 200, "{\"cleared\":" + cleared + "}");
                return true;
            }
            if ("replays".equals(tail)) {
                String replayId = admin().replay(
                    feed,
                    UiHttp.parseQueryParam(query, "partition"),
                    UiHttp.parseQueryParam(query, "fromCursor"),
                    UiHttp.parseQueryParam(query, "toCursor"),
                    UiHttp.parseQueryInstant(query, "fromTime"),
                    UiHttp.parseQueryInstant(query, "toTime"));
                UiHttp.sendJson(ex, 200, "{\"replayId\":" + UiJson.quote(replayId) + "}");
                return true;
            }
            if (tail.startsWith("replays/") && tail.endsWith("/cancel")) {
                String replayIdRaw = tail.substring("replays/".length(), tail.length() - "/cancel".length());
                if (!replayIdRaw.isEmpty() && replayIdRaw.indexOf('/') < 0) {
                    boolean cancelled = admin().cancelReplay(feed, UiHttp.decodePathSegment(replayIdRaw));
                    UiHttp.sendJson(ex, 200, "{\"cancelled\":" + cancelled + "}");
                    return true;
                }
                return false;
            }

            // Partition-level actions: partitions/{partition}/{action}
            if (tail.startsWith("partitions/")) {
                String pRest = tail.substring("partitions/".length());
                int pSlash = pRest.indexOf('/');
                if (pSlash <= 0 || pSlash == pRest.length() - 1) {
                    return false;
                }
                String partition = UiHttp.decodePathSegment(pRest.substring(0, pSlash));
                String action = pRest.substring(pSlash + 1);
                return switch (action) {
                    case "poll-now" -> {
                        admin().pollNow(feed, partition);
                        UiHttp.sendJson(ex, 200, "{\"triggered\":true}");
                        yield true;
                    }
                    case "reset" -> {
                        admin().resetAndRestart(feed, partition);
                        UiHttp.sendJson(ex, 200, "{\"reset\":true}");
                        yield true;
                    }
                    case "complete" -> {
                        admin().complete(feed, partition);
                        UiHttp.sendJson(ex, 200, "{\"completed\":true}");
                        yield true;
                    }
                    case "dedup/clear" -> {
                        int cleared = admin().clearDeduplicationKeys(feed, partition);
                        UiHttp.sendJson(ex, 200, "{\"cleared\":" + cleared + "}");
                        yield true;
                    }
                    case "seek" -> {
                        handleSeek(ex, feed, partition, query);
                        yield true;
                    }
                    default -> false;
                };
            }
            return false;
        } catch (UnsupportedOperationException e) {
            sendBadRequest(ex, e);
            return true;
        }
    }

    private void handleSeek(HttpExchange ex, String feed, String partition, @Nullable String query) throws IOException {
        admin().seek(
            feed,
            partition,
            UiHttp.parseQueryParam(query, "cursor"),
            UiHttp.parseQueryInstant(query, "time"),
            UiHttp.parseQueryParam(query, "position"));
        UiHttp.sendJson(ex, 200, "{\"sought\":true}");
    }

    /** Serializes a peek page, falling back to each entry's {@code toString()} when Jackson can't write one. */
    static String serializePeekPage(PeekPage<?> page) {
        try {
            return UiJson.write(page);
        } catch (JacksonException fallback) {
            PeekPage<String> stringified = new PeekPage<>(
                page.feed(),
                page.partition(),
                page.cursor(),
                page.entries().stream().map(String::valueOf).toList(),
                page.nextCursor(),
                page.more()
            );
            return UiJson.write(stringified);
        }
    }

    private static void sendBadRequest(HttpExchange ex, RuntimeException e) throws IOException {
        String message = Objects.requireNonNullElse(e.getMessage(), "operation_not_supported");
        UiHttp.sendJson(ex, 400, "{\"error\":" + UiJson.quote(message) + "}");
    }
}
