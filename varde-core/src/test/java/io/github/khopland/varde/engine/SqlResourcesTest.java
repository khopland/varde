package io.github.khopland.varde.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Every {@code Sql.load} name resolves to a resource, every resource is used, and none of them is PL/pgSQL. */
class SqlResourcesTest {

    private static final Path SOURCES = Path.of("src/main/java/io/github/khopland/varde/engine");
    private static final Path RESOURCES = Path.of("src/main/resources/io/github/khopland/varde/engine/sql");
    private static final Pattern LOAD = Pattern.compile("Sql\\.load\\(\"([\\w/]+)\"\\)");

    @Test
    void everyLoadedStatementExistsAndEveryResourceIsLoaded() throws IOException {
        Set<String> referenced = new TreeSet<>();
        try (Stream<Path> files = Files.list(SOURCES)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".java")).toList()) {
                Matcher m = LOAD.matcher(Files.readString(file));
                while (m.find()) {
                    referenced.add(m.group(1));
                }
            }
        }
        Set<String> present = new TreeSet<>();
        try (Stream<Path> files = Files.walk(RESOURCES)) {
            files.filter(f -> f.toString().endsWith(".sql")).forEach(f -> {
                String rel = RESOURCES.relativize(f).toString().replace('\\', '/');
                present.add(rel.substring(0, rel.length() - ".sql".length()));
            });
        }

        assertThat(referenced).isNotEmpty();
        assertThat(present).as("SQL resources").containsAll(referenced);
        assertThat(referenced).as("loaded statements").containsAll(present);
        for (String name : referenced) {
            assertThat(Sql.load(name)).as(name).isNotBlank();
        }
    }

    @Test
    void noStatementDefinesProceduralCode() throws IOException {
        try (Stream<Path> files = Files.walk(RESOURCES)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".sql")).toList()) {
                String sql = Files.readString(file).toLowerCase(Locale.ROOT);
                assertThat(sql).as(file.toString())
                    .doesNotContain("plpgsql")
                    .doesNotContain("create function")
                    .doesNotContain("create or replace function")
                    .doesNotContain("create procedure")
                    .doesNotContain("create trigger")
                    .doesNotContain("$$");
            }
        }
    }
}
