package io.github.khopland.varde.junit;

import java.lang.StackWalker.StackFrame;
import java.security.CodeSource;
import java.util.List;
import java.util.Optional;
import org.jspecify.annotations.Nullable;

/** Finds out which code made a call. */
final class CallSite {

    private static final StackWalker WALKER = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE);
    private static final String VARDE = "io.github.khopland.varde.";

    /** What stands between a caller and the driver. */
    private static final List<String> WRAPPERS = List.of("java.", "javax.", "jdk.", "sun.", "com.sun.", "com.zaxxer.", "io.agroal.", "org.postgresql.",
        VARDE + "junit.JdbcObserver", VARDE + "junit.CallSite", VARDE + "junit.CrashProbe", VARDE + "junit.ChaosProbe",
        VARDE + "junit.CrashPoints", VARDE + "engine.SchemaJdbc", VARDE + "engine.QueryTimeouts",
        VARDE + "spring.CommitConnectionDataSource", VARDE + "quarkus.runtime.SuspendingDataSource",
        VARDE + "quarkus.runtime.NonClosing");
    private static final List<String> FRAMEWORKS = List.of("org.springframework.", "org.hibernate.", "org.jooq.", "org.jdbi.",
        "org.apache.ibatis.", "org.mybatis.", "jakarta.", "kotlin.", "kotlinx.", "io.micrometer.", "io.quarkus.");

    private CallSite() {}

    /** Whether Varde itself made the JDBC call that is under way. */
    static boolean isVarde() {
        return WALKER.walk(frames -> frames.map(StackFrame::getDeclaringClass).filter(type -> !startsWith(type, WRAPPERS)).findFirst())
            .filter(CallSite::isVarde).isPresent();
    }

    /** The code of the application that got here, such as {@code ChargeHandler.handle(ChargeHandler.java:41)}. */
    static @Nullable String ofApplication() {
        Optional<StackFrame> frame = WALKER.walk(frames -> frames.filter(f -> !startsWith(f.getDeclaringClass(), WRAPPERS)
            && !startsWith(f.getDeclaringClass(), FRAMEWORKS) && !isVarde(f.getDeclaringClass())).findFirst());
        return frame.map(CallSite::describe).orElse(null);
    }

    private static String describe(StackFrame frame) {
        String type = frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1);
        String method = frame.getMethodName().replaceFirst("^lambda\\$(.*)\\$\\d+$", "$1");
        return type.replaceAll("\\$(\\d+|\\$.*)?", ".").replaceAll("\\.+$", "") + "." + method
            + "(" + frame.getFileName() + ":" + frame.getLineNumber() + ")";
    }

    private static boolean startsWith(Class<?> type, List<String> prefixes) {
        return type.getName().contains("$Proxy") || prefixes.stream().anyMatch(type.getName()::startsWith);
    }

    private static boolean isVarde(Class<?> type) {
        if (!type.getName().startsWith(VARDE)) {
            return false;
        }
        CodeSource source = type.getProtectionDomain().getCodeSource();
        return source == null || !source.getLocation().getPath().endsWith("/test-classes/"); // but for Varde's own tests
    }
}
