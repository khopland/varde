package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.feed.source.FeedSource;

/**
 * Reads a published feed's log on behalf of one {@link FeedSink}. Being an ordinary feed, a sink gets its
 * saved position, retries, pause, seek, replay, history and metrics from the feed runtime.
 */
final class RelayHandler<E> implements FeedHandler<FeedEvent<E>> {

    private final FeedLogSource<E> source;
    private final FeedPublication.Destination<E> destination;

    RelayHandler(FeedLogSource<E> source, FeedPublication.Destination<E> destination) {
        this.source = Objects.requireNonNull(source, "source");
        this.destination = Objects.requireNonNull(destination, "destination");
    }

    @Override
    public FeedSource source() {
        return source;
    }

    boolean startsAtLatest() {
        return destination.startAt() == StartAt.LATEST;
    }

    /** Runs before the transaction that moves the cursor, so a slow system doesn't hold a connection. */
    void send(List<FeedEvent<E>> events) throws Exception {
        destination.sink().send(events);
    }

    /** Nothing left to do when the cursor moves: {@link #send} ran first. */
    @Override
    public void onPage(List<FeedEvent<E>> events, FeedContext ctx) {}
}
