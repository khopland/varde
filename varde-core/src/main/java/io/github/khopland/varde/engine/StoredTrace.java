package io.github.khopland.varde.engine;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * The stack trace of a failure as it is kept with the task: where it was thrown and the application's own lines, without
 * those of Varde, Spring, Quarkus and the JDK in between, for the exception and each of its causes.
 */
final class StoredTrace {

    static final int MAX_LENGTH = 4_000;
    private static final int MAX_MESSAGE = 500;
    private static final int MAX_FRAMES = 12;
    /** Where it was thrown, whoever's code that is. */
    private static final int ALWAYS = 2;

    private static final List<String> OTHERS = List.of("java.", "javax.", "jdk.", "sun.", "com.sun.", "org.springframework.",
        "org.aopalliance.", "io.quarkus.", "io.agroal.", "org.postgresql.", "com.zaxxer.hikari.", "org.hibernate.",
        "io.github.khopland.varde.engine.", "io.github.khopland.varde.pipeline.", "io.github.khopland.varde.TopicScope",
        "io.github.khopland.varde.Decision", "io.github.khopland.varde.Checks");

    /** The classes that Quarkus makes around a bean, in the bean's own package; Spring's have {@code $$} in their name. */
    private static final Pattern QUARKUS_WRAPPER = Pattern.compile("_(ClientProxy|Subclass)$|_Invoker(Wrapper)?_");

    private StoredTrace() {}

    static String of(Throwable failure) {
        StringBuilder out = new StringBuilder();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        StackTraceElement[] outer = {};
        for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
            StackTraceElement[] frames = t.getStackTrace();
            out.append(out.isEmpty() ? "" : "Caused by: ").append(title(t)).append('\n');
            append(out, frames, frames.length - inCommon(frames, outer));
            outer = frames;
        }
        String text = out.toString().stripTrailing().replace("\0", "");
        // Both ends say most: what the handler threw, and the root cause
        return text.length() <= MAX_LENGTH ? text
            : text.substring(0, MAX_LENGTH / 2) + "\n...\n" + text.substring(text.length() - MAX_LENGTH / 2 + 5);
    }

    /** The exception that started it. */
    static Throwable rootCause(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable root = failure;
        for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
            root = t;
        }
        return root;
    }

    /** The class and message on one line, or on as many as the message has. */
    static String title(Throwable t) {
        String message = t.getMessage();
        return t.getClass().getName() + (message == null ? ""
            : ": " + (message.length() > MAX_MESSAGE ? message.substring(0, MAX_MESSAGE) + "..." : message));
    }

    private static void append(StringBuilder out, StackTraceElement[] frames, int own) {
        int shown = 0;
        int hidden = 0;
        for (int i = 0; i < own; i++) {
            if (shown < MAX_FRAMES && (i < ALWAYS || isApplication(frames[i]))) {
                hide(out, hidden);
                out.append("\tat ").append(frames[i]).append('\n');
                shown++;
                hidden = 0;
            } else {
                hidden++;
            }
        }
        hide(out, hidden);
    }

    private static void hide(StringBuilder out, int frames) {
        if (frames > 0) {
            out.append("\t... ").append(frames).append(" more\n");
        }
    }

    private static boolean isApplication(StackTraceElement frame) {
        String type = frame.getClassName();
        return !type.contains("$$") && !QUARKUS_WRAPPER.matcher(type).find() && OTHERS.stream().noneMatch(type::startsWith);
    }

    /** How many frames at the end are those of the exception that this one is the cause of. */
    private static int inCommon(StackTraceElement[] frames, StackTraceElement[] outer) {
        int common = 0;
        while (common < frames.length && common < outer.length
                && frames[frames.length - 1 - common].equals(outer[outer.length - 1 - common])) {
            common++;
        }
        return common;
    }

    /** The first line of the application's own code, or else the one that threw. */
    static @Nullable StackTraceElement origin(Throwable t) {
        StackTraceElement[] frames = t.getStackTrace();
        for (StackTraceElement frame : frames) {
            if (isApplication(frame)) {
                return frame;
            }
        }
        return frames.length > 0 ? frames[0] : null;
    }

    /**
     * Stable, low-cardinality grouping key for a failure: root-cause exception class plus top application frame
     * ({@code class.method}, without line numbers so rolling deploys do not split one outage into two groups).
     */
    static String signature(Throwable failure) {
        Throwable root = rootCause(failure);
        StackTraceElement origin = origin(root);
        String type = root.getClass().getName();
        return origin == null ? type : type + " @ " + origin.getClassName() + "." + origin.getMethodName();
    }
}
