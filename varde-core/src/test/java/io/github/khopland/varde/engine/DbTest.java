package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DbTest {

    /**
     * Complete-and-claim relies on this. The driver would split the statements up if it did not know a parameter's type,
     * and then the setting that the first one makes for its transaction is gone when the last one runs.
     */
    @ParameterizedTest
    @ValueSource(strings = { "", "?stringtype=unspecified", "?prepareThreshold=1", "?prepareThreshold=0" })
    void statementsSentTogetherAreOneTransaction(String parameters) throws Exception {
        Db db = new Db(() -> Duration.ZERO);
        List<EncodedPush> none = List.of(EncodedPush.plain("k", "text", null, null, null));
        try (HikariDataSource ds = TestDb.create(1);
             Connection conn = DriverManager.getConnection(ds.getJdbcUrl() + parameters, "postgres", "")) {
            conn.createStatement().execute("SET synchronous_commit = on");
            for (int i = 0; i < 12; i++) { // the driver changes its protocol after 5 runs
                try (Db.Results results = db.run(conn, List.of(db.asyncCommit(),
                        db.sql(TaskStore.SETTLE).column("ids", none, _ -> 1L).column("nodes", none, _ -> 1L).column("claims", none, _ -> 1)
                            .column("created", none, _ -> 0L).column("kinds", none, _ -> (short) 0)
                            .column("details", none, _ -> null).set("traces", null).set("delays", null),
                        db.sql(TaskStore.PUSH_DEDUP).set("topic", 1).set("batch", null).set("batch_member", false)
                            .column("identifiers", none, EncodedPush::identifier).column("content_types", none, EncodedPush::contentType)
                            .column("payloads", none, EncodedPush::payload).column("run_ats", none, _ -> null)
                            .set("headers", null).set("system_metas", null).set("priorities", null).set("delays", null)
                            .set("ttls", null).set("parent_ids", null).set("root_ids", null).set("dedup_keys", null)
                            .set("windows", null).set("suspended", null).set("suspend_reasons", null),
                        db.sql(Sql.load("task/push_dedup_resolve")).set("topic", 1).set("dedup_keys", List.of("d")).set("window_keys", null)))) {
                    results.skip();
                    assertThat(results.list(rs -> 1)).isEmpty();
                    results.skip();
                    results.skip();
                }
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SHOW synchronous_commit")) {
                    rs.next();
                    assertThat(rs.getString(1)).as("the setting ended with its transaction").isEqualTo("on");
                }
            }
        }
    }

    @Test
    void aFailedStatementUndoesTheOnesSentWithIt() throws Exception {
        try (HikariDataSource ds = TestDb.create(1); Connection conn = ds.getConnection()) {
            Db db = new Db(() -> Duration.ZERO);
            Db.Call register = db.sql(Sql.load("node/register")).set("name", "n").set("topics", null);
            assertThatThrownBy(() -> db.run(conn, List.of(register.set("lease_ms", 1L),
                db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", Long.MAX_VALUE)))).isInstanceOf(SQLException.class);
            assertThat(db.sql(Sql.load("node/register")).set("name", "n").set("topics", null).set("lease_ms", 1L).list(conn, rs -> 1)).hasSize(1);
        }
    }
}
