package io.github.khopland.varde.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** A mistake in a statement shows as soon as it is loaded or run. */
class SqlTest {

    @Test
    void aStatementHasAllItsPartsAndNoOthers() {
        assertThatThrownBy(() -> Sql.load("task/none")).isInstanceOf(IllegalStateException.class)
            .hasMessage("Missing SQL resource io.github.khopland.varde.engine sql/task/none.sql");
        assertThatThrownBy(() -> Sql.load("claim/context")).isInstanceOf(IllegalStateException.class)
            .hasMessage("claim/context.sql has an unfilled slot");
        assertThatThrownBy(() -> Sql.load("claim/context", "ordering", "0", "colour", "red")).isInstanceOf(IllegalStateException.class)
            .hasMessage("claim/context.sql has no slot {{colour}}");
    }

    @Test
    void aStatementGetsAValueForEachParameter() throws Exception {
        Db db = new Db(() -> Duration.ZERO);
        try (HikariDataSource ds = TestDb.create(1); Connection conn = ds.getConnection()) {
            assertThatThrownBy(() -> db.sql(Sql.load("node/register")).set("name", "n").set("lease_ms", 1L).list(conn, _ -> 1))
                .isInstanceOf(IllegalStateException.class).hasMessage("No value for SQL parameter :topics");
        }
    }

    @Test
    void aTestMovesTheClocksOfAStatement() {
        String text = Sql.load("admin/queue_snapshots").text(0);
        assertThat(text).contains("now() AS taken_at");
        assertThat(Sql.load("admin/queue_snapshots").text(-5)).isEqualTo(text.replace("now()", "(now() + interval '-5 microseconds')"));
    }
}
