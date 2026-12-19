package io.github.khopland.varde.spring;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.FeedHistoryEntry;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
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

    public VardeFeedAdminController(VardeFeeds feeds) {
        this.admin = Objects.requireNonNull(feeds, "feeds").admin();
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
        if (body.cursor() != null) {
            admin.seek(feed, partition, body.cursor());
        } else if (body.time() != null) {
            admin.seekToTime(feed, partition, body.time());
        } else if (body.position() != null) {
            switch (body.position().toLowerCase(Locale.ROOT)) {
                case "beginning" -> admin.resetToBeginning(feed, partition);
                case "latest" -> admin.resetToLatest(feed, partition);
                default -> throw new IllegalArgumentException(
                    "position must be 'beginning' or 'latest', not '" + body.position() + "'");
            }
        } else {
            throw new IllegalArgumentException("One of cursor, time, or position is required");
        }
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
        if (body == null || body.partition() == null || body.partition().isBlank()) {
            throw new IllegalArgumentException("partition is required");
        }
        String id;
        if (body.fromCursor() != null && body.toCursor() != null) {
            id = admin.replay(feed, body.partition(), body.fromCursor(), body.toCursor());
        } else if (body.fromTime() != null && body.toTime() != null) {
            id = admin.replay(feed, body.partition(), body.fromTime(), body.toTime());
        } else {
            throw new IllegalArgumentException(
                "Either (fromCursor, toCursor) or (fromTime, toTime) must be provided");
        }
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
        if (cursor != null) {
            return backward
                ? admin.peekBackward(feed, partition, cursor, limit)
                : admin.peekAt(feed, partition, cursor, limit);
        }
        return switch (from.toLowerCase(Locale.ROOT)) {
            case "beginning" -> admin.peekBeginning(feed, partition, limit);
            case "latest" -> admin.peekLatest(feed, partition, limit);
            case "current" -> admin.peekCurrent(feed, partition, limit);
            default -> throw new IllegalArgumentException(
                "from must be 'current', 'beginning', or 'latest', not '" + from + "'");
        };
    }

    @ExceptionHandler({IllegalArgumentException.class, UnsupportedOperationException.class})
    public ResponseEntity<Map<String, String>> handleBadRequest(RuntimeException ex) {
        String message = ex.getMessage() != null ? ex.getMessage() : "Invalid request";
        return ResponseEntity.badRequest().body(Map.of("error", message));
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
