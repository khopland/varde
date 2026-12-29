package io.github.khopland.varde.engine;

import io.github.khopland.varde.VardeException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.slf4j.event.Level;

/** Small helpers shared by the engine classes, and where they are public by Varde's other modules. */
public final class EngineSupport {

    static final Duration MAX_DELAY = Duration.ofDays(3650);
    private static final int MAX_TEXT = 2000;

    private EngineSupport() {}

    /**
     * Whether the JVM itself fails, such as when it is out of memory, which says nothing of the task or callback it hit. Every
     * other failure is their own, also if it is an {@link Error}. No failure ends a loop that the node needs.
     */
    static boolean isFatalError(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    /** {@code systemMeta} for others to see: what steps gave and signals brought may be secret, and is of no use to them. */
    static Map<String, String> visible(Map<String, String> systemMeta) {
        if (!systemMeta.containsKey(OnceResults.KEY) && !systemMeta.containsKey(Signals.KEY)) {
            return systemMeta;
        }
        Map<String, String> rest = new LinkedHashMap<>(systemMeta);
        rest.remove(OnceResults.KEY);
        rest.remove(Signals.KEY);
        return rest;
    }

    public static void rethrowFatal(Throwable t) {
        if (isFatalError(t)) {
            throw (Error) t;
        }
    }

    /** What failed, as an exception for whoever only takes those. Throws {@code t} if it is fatal. */
    public static Exception asException(Throwable t) {
        rethrowFatal(t);
        return t instanceof Exception e ? e : new VardeException(t.toString(), t);
    }

    /** Calls an observer, which never fails what it observes: a push that threw after it committed would be done twice. */
    public static <R extends @Nullable Object> R observed(R fallback, Supplier<R> callback) {
        try {
            return callback.get();
        } catch (Throwable t) {
            VardeEngine.log.atLevel(isFatalError(t) ? Level.ERROR : Level.DEBUG).log("Observer callback failed: {}", t.toString());
            return fallback;
        }
    }

    public static void observe(Runnable callback) {
        EngineSupport.<@Nullable Void>observed(null, () -> {
            callback.run();
            return null;
        });
    }

    static boolean hasSqlState(Throwable e, String state) {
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
