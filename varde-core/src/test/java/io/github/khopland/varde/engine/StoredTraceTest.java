package io.github.khopland.varde.engine;

import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class StoredTraceTest {

    private static final StackTraceElement HANDLER = frame("com.shop.Handler", "handle", 40);
    private static final StackTraceElement[] BELOW = {
        frame("io.github.khopland.varde.engine.TopicWorker", "run", 1), frame("java.lang.Thread", "run", 2)
    };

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
