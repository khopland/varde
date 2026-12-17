package io.github.khopland.varde.feed;

import java.util.List;

import io.github.khopland.varde.feed.source.FeedSource;

import org.jspecify.annotations.Nullable;

/**
 * Handler-class SPI for declaring a durable feed read by {@link VardeFeeds}.
 *
 * <p>Implement this interface on a plain class or DI bean (for example a Spring {@code @Component}).
 * The feed's persisted name is derived from {@link io.github.khopland.varde.VardeName @VardeName}
 * when present, or otherwise kebab-cased from the class name (stripping {@code FeedHandler},
 * {@code Handler}, or {@code Feed} suffixes).
 *
 * <p>Override at least one of {@link #onEntry(Object, FeedContext)} or
 * {@link #onPage(List, FeedContext)}. All SQL executed on {@link FeedContext#connection()} and all
 * tasks emitted via {@link FeedContext} commit atomically with the feed cursor advance (or before
 * broker acknowledgement for {@link io.github.khopland.varde.feed.source.AckSource} feeds).
 *
 * @param <E> feed entry type
 */
public interface FeedHandler<E> {

    /**
     * Returns the {@link FeedSource} to read ({@link io.github.khopland.varde.feed.source.CursorSource},
     * {@link io.github.khopland.varde.feed.source.AckSource}, or
     * {@link io.github.khopland.varde.feed.source.LiveSource}). Called once when the feed is compiled
     * before startup.
     */
    FeedSource source();

    /** Optional hook to customize this feed's {@link FeedOptions} (page size, poll interval, concurrency, etc.). */
    default void configure(FeedOptions.Builder options) {}

    /** Reading direction for cursor-backed feeds (default {@link FeedDirection#FORWARD}). */
    default FeedDirection direction() {
        return FeedDirection.FORWARD;
    }

    /**
     * Fast in-memory predicate evaluated immediately after reading a page, before deduplication,
     * task creation, or database writes. Defaults to accepting every entry.
     */
    default boolean accept(E entry) {
        return true;
    }

    /**
     * Optional persistent cross-page deduplication key for {@code entry}. Returning {@code null}
     * bypasses deduplication for that entry. Override this method to enable persistent deduplication
     * backed by {@code varde.feed_seen_key}.
     */
    default @Nullable String dedupKey(E entry) {
        return null;
    }

    /**
     * Optional stop predicate evaluated in page order on cursor-backed feeds. When an entry matches,
     * neither that entry nor any later entry on the page is processed, and the current pass ends.
     */
    default boolean stopWhen(E entry) {
        return false;
    }

    /**
     * Processes a single accepted, unseen entry inside the cursor-advance transaction. Override
     * either this method or {@link #onPage(List, FeedContext)}.
     */
    default void onEntry(E entry, FeedContext ctx) throws Exception {}

    /**
     * Processes a non-empty page of accepted, unseen entries inside the cursor-advance transaction.
     * Defaults to calling {@link #onEntry(Object, FeedContext)} for each entry in order.
     */
    default void onPage(List<E> entries, FeedContext ctx) throws Exception {
        for (E entry : entries) {
            onEntry(entry, ctx);
        }
    }

    /**
     * Optional callback invoked for each partition reset via {@link VardeFeeds#resetAndRestart} or
     * {@link FeedClient#resetAndRestart()}.
     */
    default void onReset(String partition) {}
}
