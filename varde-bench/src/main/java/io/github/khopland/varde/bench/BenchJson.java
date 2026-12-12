package io.github.khopland.varde.bench;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** The one JSON mapper the harness uses for bundles, plus small file helpers. */
final class BenchJson {

    static final JsonMapper MAPPER = JsonMapper.builder()
        .enable(SerializationFeature.INDENT_OUTPUT)
        .build();

    private static final JsonMapper COMPACT = JsonMapper.builder().build();

    private BenchJson() {}

    static String pretty(Object value) {
        return MAPPER.writeValueAsString(value) + "\n";
    }

    /** One line, for {@code .jsonl} files. */
    static String line(Object value) {
        return COMPACT.writeValueAsString(value);
    }

    static void write(Path file, Object value) {
        try {
            Files.writeString(file, pretty(value), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not write " + file, e);
        }
    }

    static void appendLine(Path file, Object value) {
        try {
            Files.writeString(file, line(value) + "\n", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not append to " + file, e);
        }
    }

    static JsonNode read(Path file) {
        try {
            return MAPPER.readTree(Files.readString(file, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read " + file, e);
        }
    }
}
