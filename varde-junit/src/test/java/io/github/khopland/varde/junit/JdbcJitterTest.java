package io.github.khopland.varde.junit;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;

class JdbcJitterTest {

    @Test
    void zeroJitterReturnsOriginalDataSource() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource ds = db.dataSource();
            assertThat(JdbcJitter.wrap(ds, 0, 1L)).isSameAs(ds);
        }
    }

    @Test
    void jitterWrapperPreservesPgConnectionUnwrapAndExecutesQueries() throws Exception {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            DataSource wrapped = JdbcJitter.wrap(db.dataSource(), 5, 12345L);
            try (Connection conn = wrapped.getConnection()) {
                assertThat(conn.isWrapperFor(PGConnection.class)).isTrue();
                assertThat(conn.unwrap(PGConnection.class)).isNotNull();
                try (PreparedStatement ps = conn.prepareStatement("SELECT 42");
                     ResultSet rs = ps.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt(1)).isEqualTo(42);
                }
            }
        }
    }
}
