package io.github.khopland.varde.feed;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Operates the feeds of an application by name, for dashboards and the like. Get it from {@link VardeFeeds#admin()}. */
public final class FeedAdmin {

    private final VardeFeeds feeds;
    private final VardeFeeds.Running running;
    private final FeedStore store;

    FeedAdmin(VardeFeeds feeds, VardeFeeds.Running running, FeedStore store) {
        this.feeds = feeds;
        this.running = running;
        this.store = store;
    }

    /**
     * This API with a limit on how long each of its statements on the feed tables may run, rounded up to whole seconds;
     * one that takes longer fails. For callers that shouldn't wait on a slow query, or keep the database busy with it,
     * such as a dashboard or a metrics scrape. Reading a feed's source, as peeking does, is up to the source.
     */
    public FeedAdmin withQueryTimeout(Duration timeout) {
        return new FeedAdmin(feeds, running, store.withQueryTimeout(timeout));
    }

    /** @throws UnknownFeedException if no feed of this name is registered */
    public FeedClient<?> feed(String name) {
        return new FeedClient<>(feeds.require(name), running, store, null);
    }

    /** The status of every feed, in the order they were registered. */
    public List<FeedStatus> statuses() {
        Map<String, List<FeedRow>> rows = store.rows(feeds.feeds().stream().map(Feed::name).toList()).stream()
            .collect(Collectors.groupingBy(FeedRow::feed));
        return feeds.feeds().stream().map(feed -> feed.status(rows.getOrDefault(feed.name(), List.of()))).toList();
    }

    /**
     * The database's clock, moved by the engine's simulated offset like the rest of Varde's time. The one to measure the
     * age of timestamps such as {@link PartitionStatus#lastMovedAt()} against, since every node shares it.
     */
    public Instant databaseNow() {
        return store.now();
    }
}
