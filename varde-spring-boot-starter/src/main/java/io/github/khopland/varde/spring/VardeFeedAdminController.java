package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.FeedHistoryEntry;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PeekPage;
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
 * Spring MVC REST controller exposing {@link VardeFeeds#admin()}: status, pause/resume/complete, cursor
 * seek/reset, deduplication key clearing, history, replays, and read-only peeking.
 *
 * <p>Registered automatically alongside {@link VardeAdminController} when
 * {@code varde.admin.enabled=true} and {@code varde-feed} is active.
 */
@RestController
@RequestMapping("${varde.admin.path:/varde/admin}/feeds")
public class VardeFeedAdminController {

    private final FeedAdmin admin;

    /** Runs each query with the default {@code varde.admin.query-timeout}; the constructor Spring uses when it scans this class. */
    @Autowired
    public VardeFeedAdminController(VardeFeeds feeds) {
        this(feeds, VardeAdminProperties.DEFAULT_QUERY_TIMEOUT);
    }

    /** @param queryTimeout timeout for each admin query; {@link Duration#ZERO} runs them without one */
    public VardeFeedAdminController(VardeFeeds feeds, Duration queryTimeout) {
        FeedAdmin feedAdmin = Objects.requireNonNull(feeds, "feeds").admin();
        this.admin = Objects.requireNonNull(queryTimeout, "queryTimeout").isZero()
            ? feedAdmin
            : feedAdmin.withQueryTimeout(queryTimeout);
    }

    @GetMapping
    public List<FeedStatus> listFeeds() {
        return admin.feedStatuses();
    }

    @GetMapping("/{feed}")
    public FeedStatus feedStatus(@PathVariable String feed) {
        return admin.feedStatus(feed);
    }

    @GetMapping("/{feed}/partitions")
    public List<PartitionStatus> partitions(@PathVariable String feed) {
        return admin.status(feed);
    }

    @GetMapping("/{feed}/history")
    public List<FeedHistoryEntry> history(
        @PathVariable String feed,
        @RequestParam(defaultValue = "50") int limit
    ) {
        return admin.history(feed, limit);
    }

    @GetMapping("/{feed}/replays")
    public List<ReplayStatus> replays(
        @PathVariable String feed,
        @RequestParam(defaultValue = "false") boolean includeFinished
    ) {
        return admin.replays(feed, includeFinished);
    }

    @PostMapping("/{feed}/pause")
    public Map<String, Boolean> pauseFeed(
        @PathVariable String feed,
        @RequestBody(required = false) @Nullable PauseRequest body
    ) {
        if (body != null) {
            admin.pause(feed, body.reason(), body.pausedBy());
        } else {
            admin.pause(feed);
        }
        return Map.of("paused", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/pause")
    public Map<String, Boolean> pausePartition(
        @PathVariable String feed,
        @PathVariable String partition,
        @RequestBody(required = false) @Nullable PauseRequest body
    ) {
        if (body != null) {
            admin.pause(feed, partition, body.reason(), body.pausedBy());
        } else {
            admin.pause(feed, partition);
        }
        return Map.of("paused", true);
    }

    @PostMapping("/{feed}/resume")
    public Map<String, Boolean> resumeFeed(@PathVariable String feed) {
        admin.resume(feed);
        return Map.of("resumed", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/resume")
    public Map<String, Boolean> resumePartition(
        @PathVariable String feed,
        @PathVariable String partition
    ) {
        admin.resume(feed, partition);
        return Map.of("resumed", true);
    }

    @PostMapping("/{feed}/complete")
    public Map<String, Boolean> completeFeed(@PathVariable String feed) {
        admin.complete(feed);
        return Map.of("completed", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/complete")
    public Map<String, Boolean> completePartition(
        @PathVariable String feed,
        @PathVariable String partition
    ) {
        admin.complete(feed, partition);
        return Map.of("completed", true);
    }

    @PostMapping("/{feed}/poll-now")
    public Map<String, Boolean> pollNowFeed(@PathVariable String feed) {
        admin.pollNow(feed);
        return Map.of("triggered", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/poll-now")
    public Map<String, Boolean> pollNowPartition(
        @PathVariable String feed,
        @PathVariable String partition
    ) {
        admin.pollNow(feed, partition);
        return Map.of("triggered", true);
    }

    @PostMapping("/{feed}/reset")
    public Map<String, Boolean> resetFeed(@PathVariable String feed) {
        admin.resetAndRestart(feed);
        return Map.of("reset", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/reset")
    public Map<String, Boolean> resetPartition(
        @PathVariable String feed,
        @PathVariable String partition
    ) {
        admin.resetAndRestart(feed, partition);
        return Map.of("reset", true);
    }

    @PostMapping("/{feed}/partitions/{partition}/seek")
    public Map<String, Boolean> seekPartition(
        @PathVariable String feed,
        @PathVariable String partition,
        @RequestBody SeekRequest body
    ) {
        if (body == null) {
            throw new IllegalArgumentException("seek request body is required");
        }
        admin.seek(feed, partition, body.cursor(), body.time(), body.position());
        return Map.of("sought", true);
    }

    @PostMapping("/{feed}/dedup/clear")
    public Map<String, Integer> clearFeedDedup(@PathVariable String feed) {
        return Map.of("cleared", admin.clearDeduplicationKeys(feed));
    }

    @PostMapping("/{feed}/partitions/{partition}/dedup/clear")
    public Map<String, Integer> clearPartitionDedup(
        @PathVariable String feed,
        @PathVariable String partition
    ) {
        return Map.of("cleared", admin.clearDeduplicationKeys(feed, partition));
    }

    @PostMapping("/{feed}/replays")
    public Map<String, String> startReplay(
        @PathVariable String feed,
        @RequestBody ReplayRequest body
    ) {
        if (body == null) {
            throw new IllegalArgumentException("partition is required");
        }
        String id = admin.replay(
            feed, body.partition(), body.fromCursor(), body.toCursor(), body.fromTime(), body.toTime());
        return Map.of("replayId", id);
    }

    @PostMapping("/{feed}/replays/{replayId}/cancel")
    public Map<String, Boolean> cancelReplay(
        @PathVariable String feed,
        @PathVariable String replayId
    ) {
        return Map.of("cancelled", admin.cancelReplay(feed, replayId));
    }

    @PostMapping("/{feed}/skip-failing")
    public Map<String, Integer> skipFailing(
        @PathVariable String feed,
        @RequestParam(defaultValue = "1") int count
    ) {
        admin.skipFailing(feed, count);
        return Map.of("skipped", count);
    }

    @PostMapping("/{feed}/seek-time")
    public Map<String, Boolean> seekFeedTime(
        @PathVariable String feed,
        @RequestBody SeekTimeRequest body
    ) {
        if (body == null || body.time() == null) {
            throw new IllegalArgumentException("time is required");
        }
        admin.seekToTime(feed, body.time());
        return Map.of("sought", true);
    }

    @GetMapping("/{feed}/partitions/{partition}/peek")
    public PeekPage<?> peek(
        @PathVariable String feed,
        @PathVariable String partition,
        @RequestParam(defaultValue = "current") String from,
        @RequestParam(required = false) @Nullable String cursor,
        @RequestParam(defaultValue = "20") int limit,
        @RequestParam(defaultValue = "false") boolean backward
    ) {
        return admin.peek(feed, partition, from, cursor, limit, backward);
    }

    /** A feed this application does not run: 404, as an unknown task or run is in the other admin controllers. */
    @ExceptionHandler(UnknownFeedException.class)
    public ResponseEntity<Map<String, String>> handleUnknownFeed(UnknownFeedException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Unknown feed";
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", message));
    }

    @ExceptionHandler({IllegalArgumentException.class, UnsupportedOperationException.class})
    public ResponseEntity<Map<String, String>> handleBadRequest(RuntimeException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
    }

    /** The feeds are not running (before startup or after shutdown), or the action does not apply now. */
    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<Map<String, String>> handleConflict(IllegalStateException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Conflict";
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", message));
    }

    public record PauseRequest(@Nullable String reason, @Nullable String pausedBy) {}

    public record SeekRequest(@Nullable String cursor, @Nullable Instant time, @Nullable String position) {}

    public record SeekTimeRequest(@Nullable Instant time) {}

    public record ReplayRequest(
        @Nullable String partition,
        @Nullable String fromCursor,
        @Nullable String toCursor,
        @Nullable Instant fromTime,
        @Nullable Instant toTime
    ) {}
}
