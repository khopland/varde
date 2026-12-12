package io.github.khopland.varde.bench;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;

import io.github.khopland.varde.junit.EmbeddedVardePostgres;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RoundTripDataSourceTest {

    @Test
    void countsWhatReachesTheServerAndDelaysEachRoundTrip() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            RoundTripDataSource ds = new RoundTripDataSource(db.dataSource(), Duration.ofMillis(5));

            long start = System.nanoTime();
            try (Connection conn = ds.getConnection()) {
                // checkout, prepare and autocommit changes do not reach the server on their own
                conn.setAutoCommit(false);
                try (PreparedStatement ps = conn.prepareStatement("SELECT ?::int")) {
                    assertThat(ds.roundTrips()).isZero();
                    ps.setInt(1, 7);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        assertThat(rs.getInt(1)).isEqualTo(7);
                    }
                }
                try (Statement st = conn.createStatement()) {
                    st.execute("SELECT 1");
                }
                conn.commit();
                conn.setAutoCommit(true);
            }
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;

            assertThat(ds.roundTrips()).isEqualTo(3);
            assertThat(elapsedMs).isGreaterThanOrEqualTo(15);
        }
    }

    @Test
    void stillLooksLikeTheWrappedPool() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            RoundTripDataSource ds = new RoundTripDataSource(db.dataSource(), Duration.ZERO);

            assertThat(ds.isWrapperFor(HikariDataSource.class)).isTrue();
            assertThat(ds.unwrap(HikariDataSource.class)).isSameAs(db.dataSource());
            assertThat(ds.unwrap(RoundTripDataSource.class)).isSameAs(ds);
        }
    }
}
