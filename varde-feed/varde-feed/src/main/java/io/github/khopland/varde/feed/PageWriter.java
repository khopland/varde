package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.util.List;

/**
 * Direct JDBC callback executed once per non-empty filtered page inside the cursor-advance
 * transaction (ideal for batch {@code INSERT}s). Commits or rolls back atomically with the feed
 * cursor and any enqueued tasks.
 */
@FunctionalInterface
public interface PageWriter<E> {

    void write(List<E> entries, Connection connection) throws Exception;
}
