package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Told of every page a feed reads, for metrics and tracing. Register it on
 * {@link VardeFeeds.Builder#observer(FeedObserver)}. What it throws is logged at debug level and otherwise ignored.
 */
@Experimental
public interface FeedObserver {

    /** Does nothing. */
    FeedObserver NOOP = new FeedObserver() {};

    /** What became of a page. */
    enum PollOutcome {
        /** Entries were read and committed. */
        PROCESSED,
        /** The source had nothing new. */
        EMPTY,
        /** It failed and is retried. */
        FAILED,
        /** Nothing was read, because the partition or feed is paused or completed. */
        SKIPPED,
        /** It failed and paused the partition, see {@link FeedHandler#stopOnError} and {@link FeedOptions#maxConsecutiveFailures}. */
        STOPPED
    }

    /**
     * A page that was read.
     *
     * @param partition the partition, also for a replay of it
     * @param raw       entries the source returned
     * @param accepted  entries left after {@link FeedHandler#filterPage}
     * @param ingested  entries handled, so without those seen before
     * @param rejected  entries that failed and were skipped
     */
    record Poll(
        String feed,
        String partition,
        boolean replay,
        PollOutcome outcome,
        int raw,
        int accepted,
        int ingested,
        int rejected,
        long durationNanos
    ) {}

    /** Open while a page is read and handled. */
    interface Scope extends AutoCloseable {

        /** Called before {@link #close()} if it fails. */
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    /** Opens a scope around a page, such as a tracing span. The scope's {@link Scope#close()} must restore the thread. */
    default Scope openPollScope(String feed, String partition, boolean replay) {
        return () -> {};
    }

    /** Called after a page has committed or failed. */
    default void onPollCompleted(Poll poll) {}

    /** This observer and then {@code next}, whose scopes are inside this one's. */
    default FeedObserver and(FeedObserver next) {
        FeedObserver first = this;
        return new FeedObserver() {
            @Override
            public Scope openPollScope(String feed, String partition, boolean replay) {
                Scope outer = first.openPollScope(feed, partition, replay);
                Scope inner;
                try {
                    inner = next.openPollScope(feed, partition, replay);
                } catch (Throwable t) {
                    outer.close();
                    throw t;
                }
                return new Scope() {
                    @Override
                    public void onError(Throwable error) {
                        inner.onError(error);
                        outer.onError(error);
                    }

                    @Override
                    public void close() {
                        try (outer) {
                            inner.close();
                        }
                    }
                };
            }

            @Override
            public void onPollCompleted(Poll poll) {
                first.onPollCompleted(poll);
                next.onPollCompleted(poll);
            }
        };
    }
}
