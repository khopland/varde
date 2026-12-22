package io.github.khopland.varde.feed;

import java.util.List;

/**
 * Reads a published feed's log on behalf of one {@link FeedSink}. Being an ordinary feed, a sink gets its
 * saved position, retries, pause, seek, replay, history and metrics from the feed runtime.
 */
record RelayHandler<E>(FeedLogSource<E> source, StartAt startAt) implements FeedHandler<FeedEvent<E>> {

    /** Runs before the transaction that moves the cursor, so a slow system doesn't hold a connection. */
    void send(List<FeedEvent<E>> events) throws Exception {
        source.sink().send(events);
    }

    /** Nothing left to do when the cursor moves: {@link #send} ran first. */
    @Override
    public void onPage(List<FeedEvent<E>> events, FeedContext ctx) {}
}
