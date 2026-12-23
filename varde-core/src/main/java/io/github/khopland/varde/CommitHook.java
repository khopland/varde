package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Callback executed on the same JDBC {@link Connection} and transaction as task completion.
 * If the task's claim was fenced, the entire transaction rolls back automatically.
 *
 * <p>If the hook throws, or Postgres refuses what it wrote, the transaction rolls back and the attempt has failed, as if
 * the handler had thrown: the topic's {@link RetryPolicy} decides whether and when the task runs again.
 */
@FunctionalInterface
public interface CommitHook {

    void onCommit(Connection connection) throws SQLException;
}
