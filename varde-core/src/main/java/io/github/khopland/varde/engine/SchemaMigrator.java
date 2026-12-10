package io.github.khopland.varde.engine;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.sql.DataSource;

import io.github.khopland.varde.VardeException;

/**
 * Applies Varde's versioned schema scripts (each at most once, tracked in {@code varde.schema_version})
 * and then the repeatable SQL state machine functions.
 *
 * <p>The scripts are the same files Flyway or Liquibase would apply, so both paths produce the same schema.
 */
public final class SchemaMigrator {

    private static final String DB_DIR = "/io/github/khopland/varde/db/";

    /** Versioned scripts in order; each records its own row in {@code varde.schema_version}. */
    private static final List<Versioned> VERSIONED = List.of(
        new Versioned(1, "V001__varde_schema.sql"),
        new Versioned(2, "V002__varde_lane_wait_and_outcome_brin.sql"),
        new Versioned(3, "V003__varde_filtered_outcome.sql")
    );
    private static final String FUNCTIONS_RESOURCE = "R__varde_functions.sql";

    private SchemaMigrator() {}

    public static void migrate(DataSource dataSource) {
        String functionsSql = loadResource(DB_DIR + FUNCTIONS_RESOURCE);
        try (Connection conn = dataSource.getConnection()) {
            boolean previousAutoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean completed = false;
            try (Statement stmt = conn.createStatement()) {
                // Serialize concurrent node startups migrating the same DB
                stmt.execute("SELECT pg_advisory_xact_lock(1003, 0)");
                Set<Integer> applied = appliedVersions(stmt);
                for (Versioned v : VERSIONED) {
                    if (!applied.contains(v.version())) {
                        stmt.execute(loadResource(DB_DIR + v.resource()));
                    }
                }
                stmt.execute(functionsSql);
                conn.commit();
                completed = true;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                throw t;
            } finally {
                if (completed || !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(previousAutoCommit);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to migrate Varde schema", e);
        }
    }

    private static Set<Integer> appliedVersions(Statement stmt) throws SQLException {
        Set<Integer> applied = new HashSet<>();
        try (ResultSet rs = stmt.executeQuery("SELECT to_regclass('varde.schema_version') IS NOT NULL")) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return applied;
            }
        }
        try (ResultSet rs = stmt.executeQuery("SELECT version FROM varde.schema_version")) {
            while (rs.next()) {
                applied.add(rs.getInt(1));
            }
        }
        return applied;
    }

    private static String loadResource(String path) {
        try (InputStream in = SchemaMigrator.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new VardeException("Missing SQL resource: " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new VardeException("Failed to read SQL resource: " + path, e);
        }
    }

    private record Versioned(int version, String resource) {}
}
