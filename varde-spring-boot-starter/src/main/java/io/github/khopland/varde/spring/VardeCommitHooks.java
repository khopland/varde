package io.github.khopland.varde.spring;

import java.util.Objects;
import java.util.function.Consumer;

import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Spring JDBC adapters for {@link Task#onCommit(CommitHook)}.
 *
 * <p>No database connection is acquired while the task handler runs. When Varde commits the task's
 * completion (or {@link Task#saveCursor(String)}), the callback runs on Varde's already-open
 * completion connection so business writes and task completion commit or roll back atomically.
 *
 * <p>Because Varde may retry the completion transaction on a transient SQL error, callbacks must be
 * idempotent.
 */
public final class VardeCommitHooks {

    private VardeCommitHooks() {}

    /**
     * Returns a {@link CommitHook} that runs {@code action} with a {@link JdbcClient} bound to
     * Varde's atomic completion connection.
     */
    public static CommitHook jdbcClient(Consumer<JdbcClient> action) {
        Objects.requireNonNull(action, "action");
        return conn -> action.accept(JdbcClient.create(new CommitConnectionDataSource(conn)));
    }

    /**
     * Returns a {@link CommitHook} that runs {@code action} with a {@link JdbcTemplate} bound to
     * Varde's atomic completion connection.
     */
    public static CommitHook jdbcTemplate(Consumer<JdbcTemplate> action) {
        Objects.requireNonNull(action, "action");
        return conn -> action.accept(new JdbcTemplate(new CommitConnectionDataSource(conn)));
    }
}
