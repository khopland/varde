package io.github.khopland.varde.bench;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Locale;
import javax.sql.DataSource;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

/** The benchmark database: engines use {@link #dataSource()}, which counts round trips; the harness uses {@link #raw()}. */
record BenchDb(RoundTripDataSource dataSource, DataSource raw, Runnable closer) implements AutoCloseable {

    /**
     * Opens the benchmark database. Engines use {@link BenchDb#dataSource()}, which counts round trips
     * and adds {@code --simulated-rtt-ms} to each; the harness's own measurement queries use
     * {@link BenchDb#raw()}.
     */
    static BenchDb open(VardeBenchmark.Config cfg) throws SQLException, IOException {
        RawDb raw = openRawDb(cfg);
        Duration rtt = Duration.ofNanos(Math.round(cfg.simulatedRttMs() * 1_000_000.0));
        return new BenchDb(new RoundTripDataSource(raw.dataSource(), rtt), raw.dataSource(), raw.closer());
    }

    private record RawDb(DataSource dataSource, Runnable closer) {}

    private static RawDb openRawDb(VardeBenchmark.Config cfg) throws SQLException, IOException {
        Integer prepareThreshold = cfg.prepareThreshold();
        if (cfg.jdbcUrl() == null) {
            EmbeddedVardePostgres.TestDatabase embedded = EmbeddedVardePostgres.createDatabase();
            if (prepareThreshold == null) {
                return new RawDb(embedded.dataSource(), embedded::close);
            }
            HikariDataSource base = embedded.dataSource();
            HikariConfig hc = new HikariConfig();
            hc.setJdbcUrl(base.getJdbcUrl());
            hc.setUsername(base.getUsername());
            hc.setPassword(base.getPassword());
            hc.setMaximumPoolSize(base.getMaximumPoolSize());
            hc.addDataSourceProperty("prepareThreshold", prepareThreshold);
            HikariDataSource ds = new HikariDataSource(hc);
            return new RawDb(ds, () -> {
                ds.close();
                embedded.close();
            });
        }
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(cfg.jdbcUrl());
        if (prepareThreshold != null) {
            hc.addDataSourceProperty("prepareThreshold", prepareThreshold);
        }
        if (cfg.user() != null) {
            hc.setUsername(cfg.user());
        }
        if (cfg.password() != null) {
            hc.setPassword(cfg.password());
        }
        hc.setMaximumPoolSize(32);
        HikariDataSource ds = new HikariDataSource(hc);
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            String database;
            try (ResultSet rs = st.executeQuery("/*bench*/ SELECT current_database()")) {
                rs.next();
                database = rs.getString(1);
            }
            if (!cfg.allowAnyDatabase() && !database.toLowerCase(Locale.ROOT).contains("bench")) {
                ds.close();
                throw new IllegalStateException("Refusing to use database " + database + ": the benchmark drops its "
                    + "varde schema. Use a database whose name contains 'bench', or pass --allow-any-database.");
            }
            if (cfg.resetsSchema()) {
                st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde CASCADE");
            }
        } catch (SQLException | RuntimeException e) {
            ds.close();
            throw e;
        }
        return new RawDb(ds, ds::close);
    }

    /** Drops what a run created in an external database ({@code --drop-after}). */
    static void dropSchemas(DataSource ds) throws SQLException {
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde CASCADE");
            st.execute("/*bench*/ DROP SCHEMA IF EXISTS varde_bench CASCADE");
        }
    }

    /** Round trips the engines have made so far. */
    long roundTrips() {
        return dataSource.roundTrips();
    }

    @Override
    public void close() {
        closer.run();
    }
}
