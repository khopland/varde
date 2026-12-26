package io.github.khopland.varde.engine;

import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.ReproJson;
import io.github.khopland.varde.VardeAdmin.LogLine;
import io.github.khopland.varde.extension.TaskLog;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.jspecify.annotations.Nullable;

/** The last lines that were logged in an attempt, in memory. {@link Committer} stores them if the attempt fails. */
final class AttemptLog implements TaskLog {

    /** So that one long line does not push out all others. */
    private static final int MAX_MESSAGE = 1_000;
    /** About what a line takes besides its logger and message. */
    private static final int LINE_BYTES = 32;

    private final FailureLogs settings;
    private final int maxMessage;
    // guarded by this
    private @Nullable ArrayDeque<LogLine> lines;
    private int bytes;

    AttemptLog(FailureLogs settings) {
        this.settings = settings;
        this.maxMessage = Math.min(MAX_MESSAGE, settings.maxBytes() / 4);
    }

    @Override
    public void add(Instant at, String level, String logger, String message) {
        LogLine line = new LogLine(at, level, cut(logger, 200), cut(message, maxMessage));
        synchronized (this) {
            if (lines == null) {
                lines = new ArrayDeque<>();
            }
            lines.add(line);
            bytes += bytes(line);
            while (lines.size() > settings.maxLines() || bytes > settings.maxBytes()) {
                bytes -= bytes(lines.remove());
            }
        }
    }

    private synchronized List<LogLine> lines() {
        return lines == null ? List.of() : List.copyOf(lines);
    }

    /** The last lines of both, by time: what a batch handler logged for all its tasks, and what belongs to one of them. */
    static List<LogLine> last(FailureLogs settings, @Nullable AttemptLog own, @Nullable AttemptLog shared) {
        List<LogLine> all = new ArrayList<>(own != null ? own.lines() : List.of());
        if (shared != null) {
            all.addAll(shared.lines());
            all.sort(Comparator.comparing(LogLine::at));
        }
        int from = all.size();
        int room = settings.maxBytes();
        while (from > 0 && all.size() - from < settings.maxLines() && bytes(all.get(from - 1)) <= room) {
            from--;
            room -= bytes(all.get(from));
        }
        return all.subList(from, all.size());
    }

    static ReproJson.Arr encode(FailureLogs settings, List<LogLine> lines) {
        return new ReproJson.Arr(lines.stream().<ReproJson.Value>map(line -> new ReproJson.Arr(List.of(
            ReproJson.Num.of(line.at().toEpochMilli()), new ReproJson.Str(line.level()), new ReproJson.Str(line.logger()),
            new ReproJson.Str(redact(settings, line.message()))))).toList());
    }

    static List<LogLine> decode(@Nullable String json) {
        if (json == null || !(ReproJson.parse(json) instanceof ReproJson.Arr lines)) {
            return List.of();
        }
        return lines.items().stream().map(item -> {
            List<ReproJson.Value> line = item.asArr().items();
            return new LogLine(Instant.ofEpochMilli(line.get(0).asLong()), line.get(1).asString(), line.get(2).asString(),
                line.get(3).asString());
        }).toList();
    }

    /** A redactor that fails must neither let the message through nor keep the failure from being committed. */
    private static String redact(FailureLogs settings, String message) {
        try {
            return cut(settings.redactor().apply(message), MAX_MESSAGE);
        } catch (RuntimeException | StackOverflowError e) {
            return "[REDACTED: the redactor failed with " + e.getClass().getName() + "]";
        }
    }

    private static String cut(String text, int most) {
        String clean = text.indexOf('\0') < 0 ? text : text.replace("\0", "");
        if (clean.length() <= most) {
            return clean;
        }
        int end = Character.isHighSurrogate(clean.charAt(most - 1)) ? most - 1 : most;
        return clean.substring(0, end) + "...";
    }

    private static int bytes(LogLine line) {
        return LINE_BYTES + line.logger().length() + utf8(line.message());
    }

    private static int utf8(String text) {
        int bytes = text.length();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            bytes += c < 0x80 ? 0 : c < 0x800 || Character.isSurrogate(c) ? 1 : 2;
        }
        return bytes;
    }

    /** What is stored with a failed attempt besides its error, as JSON: the stack trace and the log lines. */
    static String stored(Throwable cause, @Nullable FailureLogs settings, List<LogLine> lines) {
        ReproJson.Obj.Builder stored = ReproJson.Obj.builder().put("trace", StoredTrace.of(cause));
        if (settings != null && !lines.isEmpty()) {
            stored.put("logs", encode(settings, lines));
        }
        // Half a surrogate pair would not be valid JSON for Postgres; this turns it into a question mark
        return new String(ReproJson.write(stored.build()).getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
    }
}
