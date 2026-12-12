package io.github.khopland.varde.feed;

import java.sql.Connection;

/**
 * Direct JDBC callback executed for each accepted feed entry inside the cursor-advance transaction.
 * Commits or rolls back atomically with the feed cursor and any enqueued tasks.
 */
@FunctionalInterface
public interface EntryWriter<E> {

    void write(E entry, Connection connection) throws Exception;
}
