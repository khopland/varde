package io.github.khopland.varde.feed;

/**
 * Dispatches a single accepted feed entry into zero, one, or many downstream Varde tasks via a
 * {@link FeedSink}.
 *
 * @param <E> feed entry type
 */
@FunctionalInterface
public interface FeedDispatcher<E> {

    void dispatch(E entry, FeedSink sink) throws Exception;
}
