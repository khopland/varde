package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Writes the events of a {@link PublishedFeed} as a document that others fetch, such as Atom.
 *
 * @param <E> event type
 */
@Experimental
public interface FeedFormat<E> {

    /** The document's {@code Content-Type}. */
    String contentType();

    /**
     * Writes the document. The same page must give the same bytes, since its {@code ETag} is made
     * from them.
     */
    byte[] render(FeedPage<E> page) throws Exception;
}
