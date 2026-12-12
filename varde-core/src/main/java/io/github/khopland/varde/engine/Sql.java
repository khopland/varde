package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads the engine's SQL statements from {@code io/github/khopland/varde/engine/sql/<family>/<name>.sql}.
 *
 * <p>Each statement lives in exactly one resource file, grouped by the component that runs it (push, claim,
 * complete, admin, ...). The Java code and the plan-regression tests both read the same file, so a test can never
 * check a stale copy of a statement. Statements always name the default {@code varde} schema; a non-default schema
 * is applied once at the JDBC boundary by {@link SqlSchema}.
 */
final class Sql {

    private static final String ROOT = "/io/github/khopland/varde/engine/sql/";
    private static final ConcurrentHashMap<String, String> CACHE = new ConcurrentHashMap<>();

    private Sql() {}

    /** Returns the statement {@code <family>/<name>}; fails fast if the resource is missing. */
    static String load(String name) {
        return CACHE.computeIfAbsent(name, Sql::read);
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
