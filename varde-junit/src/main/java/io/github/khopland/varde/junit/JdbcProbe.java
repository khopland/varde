package io.github.khopland.varde.junit;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.engine.TaskProbe;
import java.sql.SQLException;
import java.util.List;

/** A probe that also hears of the statements and commits of tasks. */
interface JdbcProbe extends TaskProbe {

    void before(List<Task<?>> tasks, JdbcObserver.Call call) throws SQLException;

    default void after(List<Task<?>> tasks, JdbcObserver.Call call) {}
}
