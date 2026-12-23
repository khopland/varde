package io.github.khopland.varde.engine;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** What is logged from now until {@link #close}, by all threads. slf4j-simple writes it to {@link System#err}. */
final class CapturedLog implements AutoCloseable {

    private final PrintStream before = System.err;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    CapturedLog() {
        System.setErr(new PrintStream(bytes, true, StandardCharsets.UTF_8));
    }

    String text() {
        return bytes.toString(StandardCharsets.UTF_8);
    }

    /** The lines that contain all of this, without the thread that logged them. */
    List<String> lines(String... parts) {
        return text().lines().filter(line -> List.of(parts).stream().allMatch(line::contains))
            .map(line -> line.replaceFirst("^\\[[^]]*] ", "")).toList();
    }

    @Override
    public void close() {
        System.setErr(before);
    }
}
