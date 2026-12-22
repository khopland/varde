package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A statement from the {@code sql/} directory beside the class that owns it. For Varde's own modules, not part of the
 * public API. Parameters are written {@code :name::type}; {@code :now} and {@code :clock} are
 * the database's transaction and wall clock, moved by the test clock's offset. {@code {{> file}}} includes another file
 * and {@code {{name}}} is a slot that the caller of {@link #load} fills.
 */
public final class Sql {

    private static final Pattern INCLUDE = Pattern.compile("\\{\\{> ([\\w/]+)}}\\n?");
    private static final Pattern SLOT = Pattern.compile("\\{\\{\\w+}}");
    private static final Pattern COMMENT = Pattern.compile("--.*");
    private static final Pattern PARAM = Pattern.compile("(?<![:\\w]):([a-z_]+)::([a-z0-9]+(?:\\[])?)");

    record Param(String name, String type) {}

    final List<Param> params = new ArrayList<>();
    private final String template;
    private final String unshifted;

    private Sql(String text) {
        Matcher m = PARAM.matcher(COMMENT.matcher(text).replaceAll(""));
        this.template = m.replaceAll(r -> {
            params.add(new Param(r.group(1), r.group(2)));
            return "?::" + r.group(2);
        }).strip();
        this.unshifted = shifted(0L);
    }

    /** Loads a statement of the engine; {@code slots} are name, text, name, text... */
    static Sql load(String name, String... slots) {
        return load(Sql.class, name, slots);
    }

    /** Loads a statement from {@code sql/} beside {@code owner}; {@code slots} are name, text, name, text... */
    public static Sql load(Class<?> owner, String name, String... slots) {
        String text = include(owner, read(owner, name));
        for (int i = 0; i < slots.length; i += 2) {
            String slot = "{{" + slots[i] + "}}";
            if (!text.contains(slot)) {
                throw new IllegalStateException(name + ".sql has no slot " + slot);
            }
            text = include(owner, text.replace(slot, slots[i + 1]));
        }
        if (SLOT.matcher(text).find()) {
            throw new IllegalStateException(name + ".sql has an unfilled slot");
        }
        return new Sql(text);
    }

    private static String include(Class<?> owner, String text) {
        Matcher m = INCLUDE.matcher(text);
        return m.find() ? include(owner, m.replaceAll(r -> Matcher.quoteReplacement(read(owner, r.group(1))))) : text;
    }

    private static String read(Class<?> owner, String name) {
        try (InputStream in = owner.getResourceAsStream("sql/" + name + ".sql")) {
            if (in == null) {
                throw new IllegalStateException("Missing SQL resource " + owner.getPackageName() + " sql/" + name + ".sql");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read SQL resource " + name, e);
        }
    }

    /** The statement with JDBC placeholders, its clocks moved by {@code offsetMicros}. */
    String text(long offsetMicros) {
        return offsetMicros == 0L ? unshifted : shifted(offsetMicros);
    }

    private String shifted(long offsetMicros) {
        return template.replace(":now", clock("now()", offsetMicros)).replace(":clock", clock("clock_timestamp()", offsetMicros));
    }

    private static String clock(String function, long offsetMicros) {
        return offsetMicros == 0L ? function : "(" + function + " + interval '" + offsetMicros + " microseconds')";
    }
}
