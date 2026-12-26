package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.FeedClient;
import io.github.khopland.varde.feed.FeedHistoryEntry;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PeekPage;
import io.github.khopland.varde.feed.Position;
import io.github.khopland.varde.feed.ReplayStatus;
import io.github.khopland.varde.feed.UnknownFeedException;
import io.github.khopland.varde.feed.VardeFeeds;

import jakarta.inject.Singleton;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import org.jspecify.annotations.Nullable;

/** {@link FeedAdmin} over HTTP: a whole feed, or one partition of it under {@code /{feed}/partitions/{partition}}. */
@Singleton
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
@AdminErrors.Answered
public class FeedAdminResource implements AdminErrors.Refusing {
    private static final String PARTITIONS = "/partitions/";
    /** The partition is empty for the whole feed. */
    private static final String FEED = "/{feed}{partition:(/partitions/[^/]+)?}";

    private final VardeFeeds feeds;
    private final Duration queryTimeout;

    FeedAdminResource(VardeFeeds feeds, VardeConfig config) {
        this.feeds = feeds;
        this.queryTimeout = config.admin().queryTimeout();
    }

    /** Not until a request, since the feeds start after this is made. */
    private FeedAdmin admin() {
        return queryTimeout.isZero() ? feeds.admin() : feeds.admin().withQueryTimeout(queryTimeout);
    }

    private FeedClient<?> client(String feed, @Nullable String partition) {
        FeedClient<?> client = admin().feed(feed);
        return partition == null || partition.isEmpty() ? client
            : client.partition(partition.startsWith(PARTITIONS) ? partition.substring(PARTITIONS.length()) : partition);
    }

    @GET
    public List<FeedStatus> feeds() {
        return admin().statuses();
    }

    @GET
    @Path("/{feed}")
    public FeedStatus status(@PathParam("feed") String feed) {
        return admin().feed(feed).status();
    }

    @GET
    @Path("/{feed}/history")
    public List<FeedHistoryEntry> history(@PathParam("feed") String feed, @QueryParam("limit") @DefaultValue("50") int limit) {
        return admin().feed(feed).history(limit);
    }

    @GET
    @Path("/{feed}/replays")
    public List<ReplayStatus> replays(@PathParam("feed") String feed) {
        return admin().feed(feed).replays();
    }

    @GET
    @Path(FEED + "/peek")
    public PeekPage<?> peek(
        @PathParam("feed") String feed,
        @PathParam("partition") String partition,
        @QueryParam("from") @DefaultValue("current") String from,
        @QueryParam("cursor") @Nullable String cursor,
        @QueryParam("limit") @DefaultValue("20") int limit,
        @QueryParam("backward") @DefaultValue("false") boolean backward
    ) {
        Position position = Position.of(cursor, null, from);
        FeedClient<?> client = client(feed, partition);
        return backward ? client.peekBackward(position, limit) : client.peek(position, limit);
    }

    @POST
    @Path(FEED + "/pause")
    public Map<String, Boolean> pause(
        @PathParam("feed") String feed,
        @PathParam("partition") String partition,
        @Nullable PauseRequest body
    ) {
        client(feed, partition).pause(body != null ? body.reason() : null, body != null ? body.pausedBy() : null);
        return Map.of("paused", true);
    }

    @POST
    @Path(FEED + "/resume")
    public Map<String, Boolean> resume(@PathParam("feed") String feed, @PathParam("partition") String partition) {
        client(feed, partition).resume();
        return Map.of("resumed", true);
    }

    @POST
    @Path(FEED + "/complete")
    public Map<String, Boolean> complete(@PathParam("feed") String feed, @PathParam("partition") String partition) {
        client(feed, partition).complete();
        return Map.of("completed", true);
    }

    @POST
    @Path(FEED + "/poll-now")
    public Map<String, Boolean> pollNow(@PathParam("feed") String feed, @PathParam("partition") String partition) {
        client(feed, partition).pollNow();
        return Map.of("triggered", true);
    }

    @POST
    @Path(FEED + "/reset")
    public Map<String, Boolean> reset(@PathParam("feed") String feed, @PathParam("partition") String partition) {
        client(feed, partition).reset();
        return Map.of("reset", true);
    }

    @POST
    @Path(FEED + "/seek")
    public Map<String, Boolean> seek(
        @PathParam("feed") String feed,
        @PathParam("partition") String partition,
        SeekRequest body
    ) {
        client(feed, partition).seek(Position.of(body.cursor(), body.time(), body.position()));
        return Map.of("sought", true);
    }

    @POST
    @Path(FEED + "/dedup/clear")
    public Map<String, Integer> clearDedup(@PathParam("feed") String feed, @PathParam("partition") String partition) {
        return Map.of("cleared", client(feed, partition).clearDeduplicationKeys());
    }

    @POST
    @Path("/{feed}/skip-failing")
    public Map<String, Integer> skipFailing(@PathParam("feed") String feed, @QueryParam("count") @DefaultValue("1") int count) {
        admin().feed(feed).skipFailing(count);
        return Map.of("skipped", count);
    }

    @POST
    @Path("/{feed}/replays")
    public Map<String, String> startReplay(@PathParam("feed") String feed, ReplayRequest body) {
        return Map.of("replayId", client(feed, body.partition()).replay(
            Position.of(body.fromCursor(), body.fromTime(), null), Position.of(body.toCursor(), body.toTime(), null)));
    }

    @POST
    @Path("/{feed}/replays/{replayId}/cancel")
    public Map<String, Boolean> cancelReplay(@PathParam("feed") String feed, @PathParam("replayId") String replayId) {
        return Map.of("cancelled", admin().feed(feed).cancelReplay(replayId));
    }

    /**
     * 404 for a feed this application does not run. 409 if the feeds are not running, or the action does not apply now.
     */
    @Override
    public int status(RuntimeException e) {
        return e instanceof UnknownFeedException ? 404 : e instanceof IllegalStateException ? 409
            : e instanceof IllegalArgumentException || e instanceof UnsupportedOperationException ? 400 : 0;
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
