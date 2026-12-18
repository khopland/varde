package io.github.khopland.varde.feed;

import java.util.List;
import java.util.Objects;

/**
 * Lifecycle hook for observing feed polls and replays without coupling {@code varde-feed} to any
 * metrics or tracing library. Register on {@link VardeFeeds.Builder#observer(FeedObserver)}.
 */
public interface FeedObserver {

    /** No-op observer used when none is configured. */
    FeedObserver NOOP = new FeedObserver() {};

    /** No-op scope returned by default from {@link #openPollScope}. */
    Scope NOOP_SCOPE = () -> {};

    /** Outcome of a single feed poll or replay poll. */
    enum PollOutcome {
        /** At least one entry was read and the poll committed. */
        PROCESSED,
        /** The source returned no new entries. */
        EMPTY,
        /** The poll failed and will be retried according to the feed's retry policy. */
        FAILED,
        /** The partition or feed was paused or already completed; no source read occurred. */
        SKIPPED,
        /** The feed auto-paused the partition because {@link FeedHandler#stopOnError} or max consecutive failures triggered. */
        STOPPED
    }

    /** Active observation scope around one poll execution. */
    interface Scope extends AutoCloseable {

        /** Called before {@link #close()} if the poll throws an exception. */
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    /**
     * Opens a scope wrapping a poll or replay step. Implementations may start a tracing span or
     * bind thread-local context, and must restore it in {@link Scope#close()}.
     */
    default Scope openPollScope(String feed, String partition, boolean replay) {
        return NOOP_SCOPE;
    }

    /**
     * Called when a poll or replay step finishes (after committing or after catching an error).
     *
     * @param feed              feed name
     * @param partition         partition (or replay lane) name
     * @param replay            {@code true} for a bounded range replay step
     * @param outcome           poll outcome
     * @param rawCount          entries returned by the source (before filtering)
     * @param acceptedCount     entries remaining after {@link FeedHandler#filterPage}
     * @param ingestedCount     entries processed after deduplication (excluding rejected poison entries)
     * @param rejectedCount     entries rejected/dead-lettered during this poll
     * @param durationNanos     wall-clock duration of the poll in nanoseconds
     */
    default void onPollCompleted(
        String feed,
        String partition,
        boolean replay,
        PollOutcome outcome,
        int rawCount,
        int acceptedCount,
        int ingestedCount,
        int rejectedCount,
        long durationNanos
    ) {}

    /** Combines several observers into one; scopes open in order and close in reverse order. */
    static FeedObserver composite(List<FeedObserver> observers) {
        Objects.requireNonNull(observers, "observers");
        List<FeedObserver> copy = observers.stream().filter(o -> o != NOOP).toList();
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return new CompositeFeedObserver(copy);
    }
}

final class CompositeFeedObserver implements FeedObserver {

    private final List<FeedObserver> observers;

    CompositeFeedObserver(List<FeedObserver> observers) {
        this.observers = List.copyOf(observers);
    }

    @Override
    public Scope openPollScope(String feed, String partition, boolean replay) {
        Scope[] scopes = new Scope[observers.size()];
        int opened = 0;
        try {
            for (int i = 0; i < observers.size(); i++) {
                scopes[i] = observers.get(i).openPollScope(feed, partition, replay);
                opened++;
            }
        } catch (Throwable t) {
            for (int i = opened - 1; i >= 0; i--) {
                try {
                    scopes[i].close();
                } catch (Throwable suppressed) {
                    t.addSuppressed(suppressed);
                }
            }
            throw t;
        }
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                for (int i = scopes.length - 1; i >= 0; i--) {
                    scopes[i].onError(error);
                }
            }

            @Override
            public void close() {
                Throwable first = null;
                for (int i = scopes.length - 1; i >= 0; i--) {
                    try {
                        scopes[i].close();
                    } catch (Throwable t) {
                        if (first == null) {
                            first = t;
                        } else {
                            first.addSuppressed(t);
                        }
                    }
                }
                if (first instanceof RuntimeException re) {
                    throw re;
                }
                if (first instanceof Error err) {
                    throw err;
                }
            }
        };
    }

    @Override
    public void onPollCompleted(
        String feed,
        String partition,
        boolean replay,
        PollOutcome outcome,
        int rawCount,
        int acceptedCount,
        int ingestedCount,
        int rejectedCount,
        long durationNanos
    ) {
        for (FeedObserver observer : observers) {
            observer.onPollCompleted(
                feed, partition, replay, outcome, rawCount, acceptedCount, ingestedCount, rejectedCount, durationNanos);
        }
    }
}
