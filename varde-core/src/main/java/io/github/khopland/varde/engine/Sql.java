package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Loads the engine's SQL statements from {@code io/github/khopland/varde/engine/sql/<family>/<name>.sql}.
 *
 * <p>Each statement lives in exactly one resource file, grouped by the component that runs it (push, claim,
 * complete, admin, ...). The Java code and the plan-regression tests both read the same file, so a test can never
 * check a stale copy of a statement. Statements always name the default {@code varde} schema; a non-default schema
 * is applied once at the JDBC boundary by {@link SqlSchema}.
 *
 * <p>A statement that comes in variants is a template: {@link #expand} fills its {@code {{name}}} placeholders
 * once, when the class that runs it loads, so the variants cost nothing at run time. A placeholder alone on its
 * line is replaced together with the line, so an empty value leaves no blank line. Shared pieces of templates are
 * {@code fragment_*} files.
 */
final class Sql {

    private static final String ROOT = "/io/github/khopland/varde/engine/sql/";
    private static final ConcurrentHashMap<String, String> CACHE = new ConcurrentHashMap<>();

    private Sql() {}

    /** Returns the statement {@code <family>/<name>}; fails fast if the resource is missing. */
    static String load(String name) {
        return CACHE.computeIfAbsent(name, Sql::read);
    }

    private static final Pattern PLACEHOLDER = Pattern.compile("(?m)^[ \\t]*\\{\\{(\\w+)}}\\n|\\{\\{(\\w+)}}");

    /** Fills every placeholder in {@code template}; fails if one has no value or a value has no placeholder. */
    static String expand(String template, Map<String, String> values) {
        Matcher m = PLACEHOLDER.matcher(template);
        StringBuilder out = new StringBuilder(template.length());
        Set<String> used = new HashSet<>();
        while (m.find()) {
            String name = m.group(1) != null ? m.group(1) : m.group(2);
            String value = values.get(name);
            if (value == null) {
                throw new IllegalStateException("No value for SQL placeholder {{" + name + "}}");
            }
            used.add(name);
            m.appendReplacement(out, Matcher.quoteReplacement(value));
        }
        m.appendTail(out);
        if (!used.containsAll(values.keySet())) {
            throw new IllegalStateException("SQL template has no placeholder for some of " + values.keySet());
        }
        return out.toString();
    }

    private static String read(String name) {
        String path = ROOT + name + ".sql";
        try (InputStream in = Sql.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Missing SQL resource " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read SQL resource " + path, e);
        }
    }
}
