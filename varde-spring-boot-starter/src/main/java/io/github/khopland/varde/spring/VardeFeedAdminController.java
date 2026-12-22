package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.FeedClient;
import io.github.khopland.varde.feed.FeedHistoryEntry;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.UnknownFeedException;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operates the feeds of a {@link VardeFeeds} over HTTP, as {@link FeedClient} does: a whole feed, or one partition of it
 * under {@code /{feed}/partitions/{partition}}.
 *
 * <p>Registered automatically alongside {@link VardeAdminController} when
 * {@code varde.admin.enabled=true} and {@code varde-feed} is active.
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}/feeds")
public class VardeFeedAdminController {

    private static final String PARTITION = "/{feed}/partitions/{partition}";

    private final VardeFeeds feeds;
    private final Duration queryTimeout;

    /** Runs each query with the default {@code varde.admin.query-timeout}; the constructor Spring uses when it scans this class. */
    @Autowired
    public VardeFeedAdminController(VardeFeeds feeds) {
        this(feeds, VardeAdminProperties.DEFAULT_QUERY_TIMEOUT);
    }

    /** @param queryTimeout timeout for each admin query; {@link Duration#ZERO} runs them without one */
    public VardeFeedAdminController(VardeFeeds feeds, Duration queryTimeout) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
    }

    /** Not until a request, since the feeds start after this is made. */
    private FeedAdmin admin() {
        return queryTimeout.isZero() ? feeds.admin() : feeds.admin().withQueryTimeout(queryTimeout);
    }

    private FeedClient<?> client(String feed, @Nullable String partition) {
        FeedClient<?> client = admin().feed(feed);
        return partition != null ? client.partition(partition) : client;
    }

    @GetMapping
    public List<FeedStatus> feeds() {
        return admin().statuses();
    }

    @GetMapping("/{feed}")
    public FeedStatus status(@PathVariable String feed) {
        return admin().feed(feed).status();
    }

    @GetMapping("/{feed}/history")
    public List<FeedHistoryEntry> history(@PathVariable String feed, @RequestParam(defaultValue = "50") int limit) {
        return admin().feed(feed).history(limit);
    }

    @GetMapping("/{feed}/replays")
    public List<ReplayStatus> replays(@PathVariable String feed) {
        return admin().feed(feed).replays();
    }

    @GetMapping({"/{feed}/peek", PARTITION + "/peek"})
    public PeekPage<?> peek(
        @PathVariable String feed,
        @PathVariable(required = false) @Nullable String partition,
        @RequestParam(defaultValue = "current") String from,
        @RequestParam(required = false) @Nullable String cursor,
        @RequestParam(defaultValue = "20") int limit,
        @RequestParam(defaultValue = "false") boolean backward
    ) {
        Position position = Position.of(cursor, null, from);
        FeedClient<?> client = client(feed, partition);
        return backward ? client.peekBackward(position, limit) : client.peek(position, limit);
    }

    @PostMapping({"/{feed}/pause", PARTITION + "/pause"})
    public Map<String, Boolean> pause(
        @PathVariable String feed,
        @PathVariable(required = false) @Nullable String partition,
        @RequestBody(required = false) @Nullable PauseRequest body
    ) {
        client(feed, partition).pause(body != null ? body.reason() : null, body != null ? body.pausedBy() : null);
        return Map.of("paused", true);
    }

    @PostMapping({"/{feed}/resume", PARTITION + "/resume"})
    public Map<String, Boolean> resume(@PathVariable String feed, @PathVariable(required = false) @Nullable String partition) {
        client(feed, partition).resume();
        return Map.of("resumed", true);
    }

    @PostMapping({"/{feed}/complete", PARTITION + "/complete"})
    public Map<String, Boolean> complete(@PathVariable String feed, @PathVariable(required = false) @Nullable String partition) {
        client(feed, partition).complete();
        return Map.of("completed", true);
    }

    @PostMapping({"/{feed}/poll-now", PARTITION + "/poll-now"})
    public Map<String, Boolean> pollNow(@PathVariable String feed, @PathVariable(required = false) @Nullable String partition) {
        client(feed, partition).pollNow();
        return Map.of("triggered", true);
    }

    @PostMapping({"/{feed}/reset", PARTITION + "/reset"})
    public Map<String, Boolean> reset(@PathVariable String feed, @PathVariable(required = false) @Nullable String partition) {
        client(feed, partition).reset();
        return Map.of("reset", true);
    }

    @PostMapping({"/{feed}/seek", PARTITION + "/seek"})
    public Map<String, Boolean> seek(
        @PathVariable String feed,
        @PathVariable(required = false) @Nullable String partition,
        @RequestBody SeekRequest body
    ) {
        client(feed, partition).seek(Position.of(body.cursor(), body.time(), body.position()));
        return Map.of("sought", true);
    }

    @PostMapping({"/{feed}/dedup/clear", PARTITION + "/dedup/clear"})
    public Map<String, Integer> clearDedup(@PathVariable String feed, @PathVariable(required = false) @Nullable String partition) {
        return Map.of("cleared", client(feed, partition).clearDeduplicationKeys());
    }

    @PostMapping("/{feed}/skip-failing")
    public Map<String, Integer> skipFailing(@PathVariable String feed, @RequestParam(defaultValue = "1") int count) {
        admin().feed(feed).skipFailing(count);
        return Map.of("skipped", count);
    }

    @PostMapping("/{feed}/replays")
    public Map<String, String> startReplay(@PathVariable String feed, @RequestBody ReplayRequest body) {
        return Map.of("replayId", client(feed, body.partition()).replay(
            Position.of(body.fromCursor(), body.fromTime(), null), Position.of(body.toCursor(), body.toTime(), null)));
    }

    @PostMapping("/{feed}/replays/{replayId}/cancel")
    public Map<String, Boolean> cancelReplay(@PathVariable String feed, @PathVariable String replayId) {
        return Map.of("cancelled", admin().feed(feed).cancelReplay(replayId));
    }

    /**
     * 404 for a feed this application does not run, as for an unknown task or run in the other admin controllers. 409 if the
     * feeds are not running (before startup or after shutdown), or the action does not apply now.
     */
    @ExceptionHandler({IllegalArgumentException.class, UnsupportedOperationException.class, IllegalStateException.class})
    public ResponseEntity<Map<String, String>> handleRefusal(RuntimeException ex) {
        HttpStatus status = ex instanceof UnknownFeedException ? HttpStatus.NOT_FOUND
            : ex instanceof IllegalStateException ? HttpStatus.CONFLICT : HttpStatus.BAD_REQUEST;
        return ResponseEntity.status(status).body(Map.of("error", Objects.requireNonNullElse(ex.getMessage(), "Invalid request")));
    }

    public record PauseRequest(@Nullable String reason, @Nullable String pausedBy) {}

    /** Where to go on from: one of them. {@code position} is {@code beginning} or {@code latest}. */
    public record SeekRequest(@Nullable String cursor, @Nullable Instant time, @Nullable String position) {}

    /** What to read again. A feed with one partition need not name it. */
    public record ReplayRequest(
        @Nullable String partition,
        @Nullable String fromCursor,
        @Nullable String toCursor,
        @Nullable Instant fromTime,
        @Nullable Instant toTime
    ) {}
}
