package io.github.khopland.varde;

import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * How much of what a task logs is kept with an attempt that fails: the last lines, for {@link VardeAdmin#attemptErrors} and the
 * dashboard. Turned on with {@link Varde.Builder#failureLogs}, and off unless you do that, because log lines may hold personal
 * data, and then it is in the database too.
 *
 * <p>As with the stack trace, only the latest attempt has them, and only if the task had failed before or became a dead letter.
 * An attempt that succeeds writes nothing.
 *
 * @param maxLines how many lines are kept, up to {@value #MOST_LINES}
 * @param maxBytes about how much they take together, up to {@value #MOST_BYTES}. A task holds as much in memory while it runs
 * @param redactor changes a message before it is stored
 */
public record FailureLogs(int maxLines, int maxBytes, UnaryOperator<String> redactor) {

    static final int MOST_LINES = 500;
    static final int MOST_BYTES = 65_536;

    private record Mask(Pattern pattern, String replacement) {}

    private static final List<Mask> SECRETS = List.of(
        new Mask(Pattern.compile("(?i)(authorization\"?\\s*[=:]\\s*\"?)(?:(?:basic|bearer|digest)\\s+)?[^\\s\"',;]+"), "$1[REDACTED]"),
        new Mask(Pattern.compile("(?i)\\b(bearer\\s+)[\\w.~+/=-]{8,}"), "$1[REDACTED]"),
        new Mask(Pattern.compile("\\beyJ[\\w-]{8,}(?:\\.[\\w-]*){0,2}"), "[REDACTED]"),
        new Mask(Pattern.compile("(?i)((?:password|passwd|secret|token|api[_-]?key)\"?\\s*[=:]\\s*\"?)[^\\s\"',;&]+"), "$1[REDACTED]"));

    public FailureLogs {
        Checks.between(1, MOST_LINES, maxLines, "maxLines");
        Checks.between(1_000, MOST_BYTES, maxBytes, "maxBytes");
        Objects.requireNonNull(redactor, "redactor");
    }

    /** The last 50 lines, up to 8,000 bytes, with {@link #maskSecrets}. */
    public static FailureLogs defaults() {
        return new FailureLogs(50, 8_000, FailureLogs::maskSecrets);
    }

    public FailureLogs withMaxLines(int lines) {
        return new FailureLogs(lines, maxBytes, redactor);
    }

    public FailureLogs withMaxBytes(int bytes) {
        return new FailureLogs(maxLines, bytes, redactor);
    }

    /** Also puts {@code [REDACTED]} in place of everything that {@code pattern} finds in a message. */
    public FailureLogs withMask(Pattern pattern) {
        Objects.requireNonNull(pattern, "pattern");
        return withRedactor(message -> pattern.matcher(message).replaceAll("[REDACTED]"));
    }

    /** Also changes each message with {@code next}, after what has been set so far. */
    public FailureLogs withRedactor(UnaryOperator<String> next) {
        Objects.requireNonNull(next, "next");
        UnaryOperator<String> first = redactor;
        return new FailureLogs(maxLines, maxBytes, message -> next.apply(first.apply(message)));
    }

    /**
     * Masks what looks like a credential: bearer tokens, JWTs, {@code Authorization} headers, and the value after
     * {@code password=}, {@code secret=}, {@code token=} or {@code api_key=}, also with a colon. It knows no names, addresses or
     * numbers of people.
     */
    public static String maskSecrets(String message) {
        String masked = message;
        for (Mask mask : SECRETS) {
            masked = mask.pattern.matcher(masked).replaceAll(mask.replacement);
        }
        return masked;
    }
}
