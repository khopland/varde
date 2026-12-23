package io.github.khopland.varde.engine;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.engine.TaskStore.Settled;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * Logs each failed attempt as a warning, and each task that becomes a dead letter as an error with its stack trace. When
 * many tasks of a topic fail in the same place, as in an outage, it only counts the rest of them, and says how many once
 * a minute.
 */
final class FailureLog {

    /** A logger of its own, so that an application can turn it off or send it elsewhere. */
    static final String NAME = "io.github.khopland.varde.failures";
    static final Duration INTERVAL = Duration.ofMinutes(1);
    static final int IN_FULL = 10;

    private static final Logger log = LoggerFactory.getLogger(NAME);

    /** Failures that look the same: messages may differ, as they often name the task. */
    private record Kind(String topic, boolean dead, String error, @Nullable StackTraceElement origin) {}

    private final VardeEngine engine;
    /** How often each kind has occurred since the last {@link #flush}. */
    private final Map<Kind, Integer> counts = new ConcurrentHashMap<>();

    FailureLog(VardeEngine engine) {
        this.engine = engine;
    }

    /** {@code decision} is what the task came to, and {@code result} what the database made of it. */
    void settled(ActiveTaskHandle<?> task, Decision decision, Settled result, RetryPolicy policy) {
        Throwable cause = decision instanceof Decision.Retry r ? r.cause() : decision instanceof Decision.DeadLetter d ? d.cause() : null;
        boolean dead = result.outcome() == TaskStore.DEAD;
        if (cause == null || (!dead && result.outcome() != 0) || !log.isEnabledForLevel(level(dead))) {
            return;
        }
        Throwable root = StoredTrace.rootCause(cause);
        Kind kind = new Kind(task.topic(), dead, root.getClass().getName(), StoredTrace.origin(root));
        if (counts.merge(kind, 1, Integer::sum) > IN_FULL) {
            return;
        }
        boolean counted = !(decision instanceof Decision.Retry r) || r.counted();
        String attempt = !counted ? "an attempt that does not count" : "attempt " + (task.failures() + 1)
            + (policy.maxAttempts() == RetryPolicy.FOREVER ? "" : " of " + policy.maxAttempts());
        String identifier = oneLine(task.identifier());
        String step = task.step() != null ? " in step " + task.step() : "";
        if (dead) {
            log.error("{} \"{}\" gave up{} after {}. It is now a dead letter, task {}",
                task.topic(), identifier, step, attempt, task.id(), cause);
        } else {
            log.warn("{} \"{}\" failed{}, {}, {}: {}{}{}", task.topic(), identifier, step, attempt, again(result),
                oneLine(StoredTrace.title(cause)), cause.getCause() == null ? "" : ", caused by " + oneLine(StoredTrace.title(root)),
                kind.origin != null ? ", at " + kind.origin : "");
        }
    }

    /** A task that became a dead letter without a word from its handler, since its nodes died one after another. */
    void crashed(Settled result) {
        String topic = engine.topicIds.entrySet().stream().filter(t -> t.getValue() == result.topicId()).map(Map.Entry::getKey)
            .findFirst().orElse("Topic " + result.topicId());
        log.error("{}: task {} is now a dead letter, because every node that ran it died before it was done. "
            + "Does its handler crash the JVM, or use up its memory?", topic, result.taskId());
    }

    /** Says how many failures were only counted, and starts over. */
    void flush() {
        for (Kind kind : List.copyOf(counts.keySet())) {
            Integer count = counts.remove(kind);
            if (count != null && count > IN_FULL) {
                int more = count - IN_FULL;
                log.atLevel(level(kind.dead)).log("{}: {} more {}{} {} in the last minute because of {}{}", kind.topic, more,
                    kind.dead ? "task" : "attempt", more == 1 ? "" : "s", kind.dead ? "gave up" : "failed", kind.error,
                    kind.origin != null ? " at " + kind.origin : "");
            }
        }
    }

    /** Messages of Postgres have several lines, and an identifier may have been typed in by someone. */
    private static String oneLine(String text) {
        return text.lines().map(String::strip).collect(Collectors.joining(" "));
    }

    private static Level level(boolean dead) {
        return dead ? Level.ERROR : Level.WARN;
    }

    private String again(Settled result) {
        Duration wait = result.runAt() != null ? engine.housekeeper.until(result.runAt()) : Duration.ZERO;
        return wait.toMillis() > 0 ? "again in " + format(wait) : "again now";
    }

    /** As short as is still useful: {@code 250 ms}, {@code 1.2 s}, {@code 45 s}, {@code 5 min}, {@code 3 h}. */
    static String format(Duration d) {
        double seconds = d.toMillis() / 1_000.0;
        if (seconds < 0.95) {
            return d.toMillis() + " ms";
        }
        if (seconds < 9.95) {
            return String.format(Locale.ROOT, "%.1f s", seconds).replace(".0 ", " ");
        }
        return seconds < 120 ? Math.round(seconds) + " s" : seconds < 7_200 ? Math.round(seconds / 60) + " min"
            : Math.round(seconds / 3_600) + " h";
    }
}
