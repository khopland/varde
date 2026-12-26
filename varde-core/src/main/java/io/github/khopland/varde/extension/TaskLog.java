package io.github.khopland.varde.extension;

import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.TopicScope;
import java.time.Instant;

/**
 * Takes the lines that are logged while a task runs. They stay in memory, and only the last ones are stored with the attempt,
 * if it fails. Connects a logging framework: its appender gives each line to {@link TopicScope#log()}, as the Spring Boot
 * starter does for Logback.
 *
 * <p>There is one if {@link FailureLogs} are turned on.
 */
public interface TaskLog {

    /**
     * Adds a line. Cheap, and may be called from several threads at once. What the limits leave no room for is dropped, the
     * oldest lines first.
     *
     * @param level such as {@code WARN}
     * @param message what was logged, with its arguments filled in. Secrets are masked before it is stored
     */
    void add(Instant at, String level, String logger, String message);
}
