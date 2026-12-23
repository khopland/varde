package io.github.khopland.varde.engine;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;

/** Stands in for functions of Postgres, so that a test can change their answers. The schema comes before {@code pg_catalog}. */
final class FakeServer {

    private final HikariDataSource ds;

    /** @param ds a pool on a database of its own, before any node uses it */
    FakeServer(HikariDataSource ds) throws SQLException {
        this.ds = ds;
        TestDb.update(ds, "CREATE SCHEMA fake");
        TestDb.update(ds, "CREATE TABLE fake.server AS SELECT pg_postmaster_start_time() AS started, interval '0' AS ahead");
        for (String clock : List.of("now", "clock_timestamp")) {
            TestDb.update(ds, "CREATE FUNCTION fake." + clock + "() RETURNS timestamptz LANGUAGE sql STABLE"
                + " AS 'SELECT pg_catalog." + clock + "() + ahead FROM fake.server'");
        }
        TestDb.update(ds, "CREATE FUNCTION fake.pg_postmaster_start_time() RETURNS timestamptz LANGUAGE sql STABLE"
            + " AS 'SELECT started FROM fake.server'");
        TestDb.update(ds, "DO $$ BEGIN EXECUTE 'ALTER DATABASE ' || current_database() || ' SET search_path = fake, pg_catalog, public'; END $$");
        ds.getHikariPoolMXBean().softEvictConnections();
    }

    /** As if Postgres had started just now, or another server had taken over. */
    void restarted() throws SQLException {
        TestDb.update(ds, "UPDATE fake.server SET started = pg_catalog.now()");
    }

    /** Sets the clock of the database this far from the one of the nodes. Their leases stay as long as they were. */
    void setClock(Duration ahead) throws SQLException {
        TestDb.update(ds, "WITH before AS (SELECT ahead FROM fake.server), moved AS (UPDATE fake.server SET ahead = interval '1 second' * "
            + ahead.toSeconds() + ") UPDATE varde.node SET expires_at = expires_at - before.ahead + interval '1 second' * "
            + ahead.toSeconds() + " FROM before");
    }
}
