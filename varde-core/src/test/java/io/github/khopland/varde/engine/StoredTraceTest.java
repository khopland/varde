package io.github.khopland.varde.engine;

import io.github.khopland.varde.Decision;
import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class StoredTraceTest {

    private static final StackTraceElement HANDLER = frame("com.shop.Handler", "handle", 40);
    private static final StackTraceElement[] BELOW = {
        frame("io.github.khopland.varde.engine.TopicWorker", "run", 1), frame("java.lang.Thread", "run", 2)
    };

    @Test
    void leavesOutQuarkusAndTheClassesItMakes() {
        Exception e = thrown(new IllegalStateException("no stock"), Stream.of(
            frame("io.agroal.pool.ConnectionPool", "getConnection", 1),
            frame("io.quarkus.agroal.runtime.Pools", "get", 2),
            frame("com.shop.Stock_Subclass", "take", 3),
            frame("com.shop.Stock_ClientProxy", "take", 4),
            frame("com.shop.Handler_handle_Invoker_1a2b", "invoke", 5),
            HANDLER));
        assertThat(StoredTrace.origin(e)).isEqualTo(frame("com.shop.Handler", "handle", 40));
        assertThat(StoredTrace.of(e)).endsWith("\t... 3 more\n\tat com.shop.Handler.handle(Handler.java:40)\n\t... 2 more");
    }

    /** Or all reasons that are given as text would be one group of dead letters. */
    @Test
    void aReasonWithoutAnExceptionComesFromTheHandler() {
        Exception cause = (Exception) ((Decision.DeadLetter) Decision.deadLetter("no such customer")).cause();
        StackTraceElement made = cause.getStackTrace()[0];
        assertThat(StoredTrace.origin(thrown(cause, Stream.of(made, HANDLER)))).isEqualTo(HANDLER);
    }

    @Test
    void anArgumentThatIsRefusedComesFromTheHandler() {
        IllegalArgumentException refused = catchThrowableOfType(IllegalArgumentException.class, () -> Decision.later(Duration.ofSeconds(-1)));
        Stream<StackTraceElement> own = Stream.of(refused.getStackTrace()).takeWhile(frame -> !frame.getClassName().equals(getClass().getName()));
        assertThat(StoredTrace.origin(thrown(refused, Stream.concat(own, Stream.of(HANDLER))))).isEqualTo(HANDLER);
    }

    @Test
    void showsWhereItWasThrownAndTheApplicationsOwnLines() {
        Exception e = thrown(new IllegalStateException("no stock"), Stream.of(
            frame("java.util.Objects", "requireNonNull", 1),
            frame("java.util.Optional", "orElseThrow", 2),
            frame("org.springframework.aop.Proxy", "invoke", 3),
            frame("com.shop.Stock$$SpringCGLIB$$0", "take", 4),
            frame("com.shop.Stock", "take", 5),
            HANDLER));
        assertThat(StoredTrace.of(e)).isEqualTo("""
            java.lang.IllegalStateException: no stock
            \tat java.util.Objects.requireNonNull(Objects.java:1)
            \tat java.util.Optional.orElseThrow(Optional.java:2)
            \t... 2 more
            \tat com.shop.Stock.take(Stock.java:5)
            \tat com.shop.Handler.handle(Handler.java:40)
            \t... 2 more""");
        assertThat(StoredTrace.origin(e)).isEqualTo(frame("com.shop.Stock", "take", 5));
    }

    @Test
    void showsEachCauseWithoutTheLinesOfTheOneBefore() {
        Exception root = thrown(new IllegalArgumentException("bad row"), Stream.of(frame("com.shop.Rows", "read", 7), HANDLER));
        Exception e = thrown(new RuntimeException("can't load", root), Stream.of(HANDLER));
        assertThat(StoredTrace.of(e)).isEqualTo("""
            java.lang.RuntimeException: can't load
            \tat com.shop.Handler.handle(Handler.java:40)
            \tat io.github.khopland.varde.engine.TopicWorker.run(TopicWorker.java:1)
            \t... 1 more
            Caused by: java.lang.IllegalArgumentException: bad row
            \tat com.shop.Rows.read(Rows.java:7)""");
        assertThat(StoredTrace.rootCause(e)).isSameAs(root);
    }

    @Test
    void aCauseMayHaveNoLinesOfItsOwn() {
        Exception root = thrown(new IllegalArgumentException("bad row"), Stream.of(HANDLER));
        assertThat(StoredTrace.of(thrown(new RuntimeException("same place", root), Stream.of(HANDLER))))
            .endsWith("Caused by: java.lang.IllegalArgumentException: bad row");
        assertThat(StoredTrace.of(thrown(new RuntimeException("further in", root), Stream.of(frame("com.shop.Rows", "read", 7), HANDLER))))
            .endsWith("Caused by: java.lang.IllegalArgumentException: bad row");
    }

    @Test
    void isShortHoweverLongTheFailureIs() {
        Exception e = thrown(new IllegalStateException("root cause"), IntStream.range(0, 500).mapToObj(i -> frame("com.shop.Tree", "walk", i)));
        for (int i = 0; i < 20; i++) {
            e = thrown(new RuntimeException("m".repeat(5_000), e), Stream.of(frame("com.shop.Layer" + i, "call", i)));
        }
        String trace = StoredTrace.of(e);
        assertThat(trace).hasSizeLessThanOrEqualTo(StoredTrace.MAX_LENGTH)
            .startsWith("java.lang.RuntimeException: mmm").contains("\n...\n").contains("Caused by: java.lang.IllegalStateException: root cause");
    }

    @Test
    void keepsAsMuchAsTheLimitsSay() {
        Exception deep = thrown(new RuntimeException("deep"), IntStream.range(0, 20).mapToObj(i -> frame("com.shop.Tree", "walk", i)));
        assertThat(StoredTrace.of(deep).lines().filter(line -> line.contains("Tree.walk"))).hasSize(12);
        assertThat(StoredTrace.of(deep)).endsWith("\t... 10 more");

        assertThat(StoredTrace.title(new RuntimeException("m".repeat(500)))).endsWith("m");
        assertThat(StoredTrace.title(new RuntimeException("m".repeat(501)))).endsWith("m...").hasSize("java.lang.RuntimeException: ".length() + 503);

        Exception wide = new RuntimeException("");
        wide.setStackTrace(new StackTraceElement[] {new StackTraceElement("x", "y", null, -1)});
        int room = StoredTrace.MAX_LENGTH - StoredTrace.of(wide).length();
        wide.setStackTrace(new StackTraceElement[] {new StackTraceElement("x".repeat(1 + room), "y", null, -1)});
        assertThat(StoredTrace.of(wide)).hasSize(StoredTrace.MAX_LENGTH).doesNotContain("...");
        wide.setStackTrace(new StackTraceElement[] {new StackTraceElement("x".repeat(2 + room), "y", null, -1)});
        assertThat(StoredTrace.of(wide)).hasSize(StoredTrace.MAX_LENGTH).contains("...");
    }

    @Test
    void toleratesWhatExceptionsMayBeLike() {
        Exception a = new Exception("a");
        a.initCause(new Exception("b\0", a));
        assertThat(StoredTrace.of(a)).contains("java.lang.Exception: a", "Caused by: java.lang.Exception: b").doesNotContain("\0");
        Exception bare = new RuntimeException(null, null, false, false) {};
        assertThat(StoredTrace.of(bare)).isEqualTo(bare.getClass().getName());
        assertThat(StoredTrace.origin(bare)).isNull();
    }

    private static <E extends Exception> E thrown(E e, Stream<StackTraceElement> above) {
        e.setStackTrace(Stream.concat(above, List.of(BELOW).stream()).toArray(StackTraceElement[]::new));
        return e;
    }

    private static StackTraceElement frame(String type, String method, int line) {
        return new StackTraceElement(type, method, type.replaceAll(".*\\.|\\$.*", "") + ".java", line);
    }
}
