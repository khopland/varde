package io.github.khopland.varde.ui;

import com.sun.net.httpserver.HttpExchange;
import io.github.khopland.varde.feed.FeedClient;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.VardeFeeds;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;
import tools.jackson.core.JacksonException;

/**
 * Operates the feeds of a {@link VardeFeeds}. {@link VardeUiServer} pauses and resumes other feeds itself, so a
 * dashboard that runs on its own can do that too.
 */
final class FeedsUiHandler implements FeedsUiEndpoint {

    private final VardeFeeds feeds;

    FeedsUiHandler(VardeFeeds feeds) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
    }

    private FeedClient<?> client(FeedPath path) {
        FeedClient<?> feed = feeds.admin().withQueryTimeout(VardeUiServer.ADMIN_QUERY_TIMEOUT).feed(path.feed());
        return path.partition() != null ? feed.partition(path.partition()) : feed;
    }

    @Override
    public boolean handleGet(HttpExchange ex, FeedPath path) throws IOException {
        if (path.partition() == null || !path.action().equals("peek")) {
            return false;
        }
        String query = ex.getRequestURI().getRawQuery();
        try {
            FeedClient<?> feed = client(path);
            Position from = Position.of(UiHttp.parseQueryParam(query, "cursor"), null,
                Objects.requireNonNullElse(UiHttp.parseQueryParam(query, "from"), "current"));
            int limit = UiHttp.parseQueryInt(query, "limit", 20);
            boolean backward = Boolean.parseBoolean(UiHttp.parseQueryParam(query, "backward"));
            UiHttp.sendJson(ex, 200, serializePeekPage(backward ? feed.peekBackward(from, limit) : feed.peek(from, limit)));
        } catch (UnsupportedOperationException e) {
            sendBadRequest(ex, e);
        }
        return true;
    }

    @Override
    public boolean handlePost(HttpExchange ex, FeedPath path) throws IOException {
        if ((path.action().equals("pause") || path.action().equals("resume")) && !feeds.isRegistered(path.feed())) {
            return false;
        }
        try {
            Map<String, ?> done = operate(client(path), path.action(), ex.getRequestURI().getRawQuery());
            if (done == null) {
                return false;
            }
            UiHttp.sendJson(ex, 200, UiJson.write(done));
        } catch (UnsupportedOperationException e) {
            sendBadRequest(ex, e);
        }
        return true;
    }

    /** Returns what to answer, or null if there is no such action. */
    private static @Nullable Map<String, ?> operate(FeedClient<?> feed, String action, @Nullable String query) {
        return switch (action) {
            case "pause" -> {
                feed.pause(UiHttp.reason(query), UiFeeds.PAUSED_BY);
                yield Map.of("paused", true);
            }
            case "resume" -> {
                feed.resume();
                yield Map.of("resumed", true);
            }
            case "poll-now" -> {
                feed.pollNow();
                yield Map.of("triggered", true);
            }
            case "reset" -> {
                feed.reset();
                yield Map.of("reset", true);
            }
            case "complete" -> {
                feed.complete();
                yield Map.of("completed", true);
            }
            case "seek" -> {
                feed.seek(position(query, "cursor", "time"));
                yield Map.of("sought", true);
            }
            case "skip-failing" -> {
                int count = UiHttp.parseQueryInt(query, "count", 1);
                feed.skipFailing(count);
                yield Map.of("skipped", count);
            }
            case "dedup/clear" -> Map.of("cleared", feed.clearDeduplicationKeys());
            case "replays" -> {
                String partition = UiHttp.parseQueryParam(query, "partition");
                yield Map.of("replayId", (partition != null ? feed.partition(partition) : feed)
                    .replay(position(query, "fromCursor", "fromTime"), position(query, "toCursor", "toTime")));
            }
            default -> {
                String replay = UiHttp.extractMiddle(action, "replays/", "/cancel");
                yield replay == null ? null : Map.of("cancelled", feed.cancelReplay(UiHttp.decodePathSegment(replay)));
            }
        };
    }

    private static Position position(@Nullable String query, String cursor, String time) {
        return Position.of(UiHttp.parseQueryParam(query, cursor), UiHttp.parseQueryInstant(query, time),
            UiHttp.parseQueryParam(query, "position"));
    }

    /** Serializes a peek page, falling back to each entry's {@code toString()} when Jackson can't write one. */
    static String serializePeekPage(PeekPage<?> page) {
        try {
            return UiJson.write(page);
        } catch (JacksonException fallback) {
            return UiJson.write(new PeekPage<>(page.feed(), page.partition(), page.cursor(),
                page.entries().stream().map(String::valueOf).toList(), page.nextCursor(), page.more()));
        }
    }

    private static void sendBadRequest(HttpExchange ex, RuntimeException e) throws IOException {
        UiHttp.sendJson(ex, 400, UiJson.write(Map.of("error", Objects.requireNonNullElse(e.getMessage(), "operation_not_supported"))));
    }
}
