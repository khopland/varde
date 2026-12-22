package io.github.khopland.varde.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Every statement is used, and none of them defines procedural code. A name that does not exist fails when it is loaded. */
class SqlResourcesTest {

    private static final Path SOURCES = Path.of("src/main/java/io/github/khopland/varde/engine");
    private static final Path RESOURCES = Path.of("src/main/resources/io/github/khopland/varde/engine/sql");

    @Test
    void everyStatementIsUsed() throws IOException {
        Map<Path, String> statements = read(RESOURCES);
        String sources = String.join("\n", read(SOURCES).values());
        String all = sources + String.join("\n", statements.values());
        assertThat(statements).isNotEmpty().allSatisfy((file, sql) -> {
            String name = RESOURCES.relativize(file).toString().replace('\\', '/').replace(".sql", "");
            assertThat(sources.contains('"' + name + '"') || all.contains("{{> " + name + "}}")).as(name).isTrue();
        });
    }

    @Test
    void noStatementDefinesProceduralCode() throws IOException {
        assertThat(read(RESOURCES)).allSatisfy((file, sql) -> assertThat(sql.toLowerCase(Locale.ROOT))
            .doesNotContain("plpgsql", "create function", "create or replace function", "create procedure", "create trigger", "$$"));
    }

    private static Map<Path, String> read(Path root) throws IOException {
        Map<Path, String> texts = new TreeMap<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                texts.put(file, Files.readString(file));
            }
        }
        return texts;
    }
}
