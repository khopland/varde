package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Callback executed on the same JDBC {@link Connection} and transaction as task completion.
 * If the task's claim was fenced, the entire transaction rolls back automatically.
 */
@FunctionalInterface
public interface CommitHook {

    void onCommit(Connection connection) throws SQLException;
}
