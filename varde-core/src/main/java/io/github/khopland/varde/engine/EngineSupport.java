package io.github.khopland.varde.engine;

import java.sql.SQLException;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/** Small helpers shared by the engine classes. */
final class EngineSupport {

    static final Duration MAX_DELAY = Duration.ofDays(3650);
    private static final int MAX_TEXT = 2000;

    private EngineSupport() {}

    /** Whether the JVM cannot go on; every other failure is a task's or a callback's own. */
    static boolean isFatalError(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    static void rethrowFatal(Throwable t) {
        if (isFatalError(t)) {
            throw (Error) t;
        }
    }

    static boolean hasSqlState(RuntimeException e, String state) {
        return e.getCause() instanceof SQLException sql && state.equals(sql.getSQLState());
    }

    /** The delay in microseconds, between zero and ten years; a positive one never becomes zero. */
    static long micros(Duration delay) {
        if (delay.isNegative()) {
            return 0L;
        }
        Duration d = delay.compareTo(MAX_DELAY) > 0 ? MAX_DELAY : delay;
        long micros = d.toSeconds() * 1_000_000L + d.toNanosPart() / 1_000L;
        return micros == 0L && d.isPositive() ? 1L : micros;
    }

    static void validateNoNul(String value, String field) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(field + " must not contain NUL characters");
        }
    }

    static String formatError(@Nullable String step, Throwable t) {
        String message = t.getMessage();
        return formatText((step != null ? "[step:" + step + "] " : "") + t.getClass().getName()
            + (message != null ? ": " + message : ""));
    }

    /** Text as Postgres takes it, cut to a reasonable length. */
    static String formatText(String text) {
        String clean = text.replace("\0", "");
        return clean.length() > MAX_TEXT ? clean.substring(0, MAX_TEXT) : clean;
    }

    static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
