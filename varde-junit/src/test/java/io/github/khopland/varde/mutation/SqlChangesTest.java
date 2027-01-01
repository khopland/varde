package io.github.khopland.varde.mutation;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SqlChangesTest {

    @Test
    void changesOneThingAtATime() {
        assertThat(SqlChanges.of("""
            -- id = 1 is not a change, and neither is 'a < b'
            UPDATE varde.run_queue q SET stage = 1
            WHERE q.run_at <= :now AND q.kind = '1'
            """)).extracting(SqlChanges.Change::name).containsExactly(
            "UPDATE varde.run_queue q SET stage = [1 -> q.stage]",
            "UPDATE varde.run_queue q SET stage = [1 -> 2]",
            "WHERE [q.run_at <= :now -> true] AND q.kind = '1'",
            "WHERE q.run_at [<= -> <] :now AND q.kind = '1'",
            "WHERE q.run_at <= :now AND [q.kind = '1' -> true]",
            "WHERE q.run_at <= :now AND q.kind [= -> <>] '1'");
    }

    @Test
    void theClaimStatementsHaveEveryChangeThatIsExplained() throws IOException {
        Path root = Files.isDirectory(Path.of("varde-core")) ? Path.of("") : Path.of("..");
        Set<String> names = SqlMutations.mutants(root.resolve("varde-core/src/main/resources/io/github/khopland/varde/engine/sql"), "claim")
            .stream().map(SqlMutations.Mutant::name).collect(Collectors.toSet());
        Explained explained = new Explained(root.resolve("varde-junit/src/test/mutation/sql-changes-explained.txt"));
        assertThat(explained.unknown(names)).as("changes in sql-changes-explained.txt that the statements don't have anymore").isEmpty();
    }

    @Test
    void aChangeThatSurvivesNeedsAReasonAndAReasonNeedsAChangeThatSurvives(@TempDir Path dir) throws IOException {
        Path file = Files.writeString(dir.resolve("explained.txt"), """
            # A comment
            one [a -> b]
            two [a -> b]
                They come to
                the same
            """);
        Explained explained = new Explained(file);
        Set<String> all = Set.of("one [a -> b]", "two [a -> b]", "three [a -> b]");
        assertThat(explained.check(all, Set.of("one [a -> b]", "two [a -> b]"), Set.of())).isTrue();
        assertThat(explained.check(all, all, Set.of())).isFalse();
        assertThat(explained.check(all, Set.of("one [a -> b]"), Set.of())).isFalse();
        assertThat(explained.check(all, Set.of("one [a -> b]"), Set.of("two [a -> b]"))).as("it may not do so elsewhere").isTrue();
        assertThat(explained.unknown(Set.of("one [a -> b]"))).containsExactly("two [a -> b]");
    }
}
